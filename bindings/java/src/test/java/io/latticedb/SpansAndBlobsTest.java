package io.latticedb;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class SpansAndBlobsTest {

    @Test
    void deduplicatesBlobsSlicesSubspansIndexesFtsReadsRangesAndRunsGc() {
        String docText = "# Lineage\n"
                + "Content-addressed BLAKE3 blobs keep graph records compact.\n"
                + "## Ranged\n"
                + "Stream any byte slice without loading untouched chunks.\n";
        String sec1 = "Content-addressed BLAKE3 blobs keep graph records compact.";
        String sec2 = "Stream any byte slice without loading untouched chunks.";
        byte[] rawBin = new byte[]{0x00, (byte) 0xFF, 0x42, (byte) 0x80, 0x13};

        try (Database db = Database.open(":memory:", OpenOptions.defaults().create(true))) {
            db.createNodeFtsIndex("Chunk", "body");

            Span[] holders = new Span[4];
            long binNodeId = db.write(tx -> {
                Span full = tx.putTextBlob(docText);
                Span dup = tx.putBlob(docText.getBytes(StandardCharsets.UTF_8), true);
                assertEquals(full, dup);
                assertEquals("# Lineage", tx.readSpanText(full, 0L, 9L));

                Span s1 = full.slice(docText.indexOf(sec1), sec1.getBytes(StandardCharsets.UTF_8).length);
                Span s2 = full.slice(docText.indexOf(sec2), sec2.getBytes(StandardCharsets.UTF_8).length);
                holders[0] = full;
                holders[1] = s1;
                holders[2] = s2;

                Node doc = tx.createNode(List.of("Doc"), Map.of("content", full));
                Node c1 = tx.createNode(List.of("Chunk"), Map.of("idx", 1L, "body", s1));
                Node c2 = tx.createNode(List.of("Chunk"), Map.of("idx", 2L, "body", s2, "pieces", List.of(s1, s2)));
                tx.createEdge(doc.id(), c1.id(), "HAS_CHUNK");
                tx.createEdge(doc.id(), c2.id(), "HAS_CHUNK");

                Span bSpan = tx.putBlob(rawBin, false);
                holders[3] = bSpan;
                return tx.createNode(List.of("Binary"), Map.of("payload", bSpan)).id();
            });

            QueryResult qr = db.query(
                    "MATCH (c:Chunk) WHERE c.body @@ 'BLAKE3' "
                            + "RETURN c.idx AS idx, c.body AS sp, byte_size(c.body) AS sz, text(c.body) AS txt");
            assertEquals(1, qr.rows().size());
            assertEquals(holders[1], qr.rows().get(0).get("sp"));
            assertEquals((long) sec1.length(), qr.rows().get(0).get("sz"));
            assertEquals(sec1, qr.rows().get(0).get("txt"));

            QueryResult paramQr = db.query(
                    "RETURN $sp AS sp, text(subspan($sp, 0, 6)) AS prefix",
                    Map.of("sp", holders[2]));
            assertEquals(holders[2], paramQr.rows().get(0).get("sp"));
            assertEquals("Stream", paramQr.rows().get(0).get("prefix"));

            assertEquals("any byte slice", db.readSpanText(holders[2], 7L, 14L));
            assertArrayEquals(rawBin, db.readSpan(holders[3]));
            db.read(tx -> {
                assertEquals(holders[3], tx.getProperty(binNodeId, "payload").orElseThrow());
                return null;
            });

            QueryException badContains = assertThrows(QueryException.class, () ->
                    db.query("MATCH (c:Chunk) WHERE c.body CONTAINS 'BLAKE3' RETURN c"));
            assertTrue(badContains.getMessage().contains("text("));

            BlobsGcStats gc = db.blobsGc();
            assertTrue(gc.chunksCompacted() >= 0L);
            assertTrue(gc.bytesReclaimed() >= 0L);
        }
    }

    @Test
    void ftsIdentifiersStemmingAndTrigrams() {
        try (Database db = Database.open(":memory:", OpenOptions.defaults().create(true))) {
            db.createNodeFtsIndex("Symbol", "qname", FtsIndexOptions.code());
            db.createNodeFtsIndex("Symbol", "doc");

            db.write(tx -> {
                tx.createNode(List.of("Symbol"), Map.of(
                        "qname", "api_purchaseorder_2",
                        "doc", "Validate and persist purchase orders"
                ));
                tx.createNode(List.of("Symbol"), Map.of(
                        "qname", "cord_murder_helper",
                        "doc", "Unrelated trigram collision distractor"
                ));
                return null;
            });

            QueryResult qr = db.query(
                    "MATCH (s:Symbol) WHERE s.qname @@ 'order' AND s.doc @@ 'purchasing' RETURN s.qname AS q");
            assertEquals(1, qr.rows().size());
            assertEquals("api_purchaseorder_2", qr.rows().get(0).get("q"));
        }
    }
}
