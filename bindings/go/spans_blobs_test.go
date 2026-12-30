package latticedb_test

import (
	"bytes"
	"math"
	"strings"
	"testing"

	latticedb "github.com/jeffhajewski/latticedb/bindings/go"
)

func TestSpansAndContentAddressedBlobs(t *testing.T) {
	db, err := latticedb.Open(":memory:", latticedb.OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer db.Close()

	if err := db.CreateNodeFTSIndex("Chunk", "body"); err != nil {
		t.Fatalf("CreateNodeFTSIndex failed: %v", err)
	}

	const docText = "# Lineage\nContent-addressed BLAKE3 blobs keep graph nodes compact.\n## Streaming\nRanged span reads load only touched chunks.\n"
	sec1 := "Content-addressed BLAKE3 blobs keep graph nodes compact."
	sec2 := "Ranged span reads load only touched chunks."
	rawBin := []byte{0x00, 0xFF, 0x42, 0x80, 0x13}

	var fullSpan, span1, span2, binSpan latticedb.Span
	var binNodeID latticedb.NodeID

	err = db.Update(func(tx *latticedb.Tx) error {
		var putErr error
		fullSpan, putErr = tx.PutTextBlob(docText)
		if putErr != nil {
			return putErr
		}
		dupSpan, putErr := tx.PutBlob([]byte(docText), true)
		if putErr != nil {
			return putErr
		}
		if fullSpan != dupSpan {
			t.Fatalf("expected deduplicated span %+v == %+v", fullSpan, dupSpan)
		}

		// Uncommitted ranged read inside write transaction
		head, readErr := tx.ReadSpanText(fullSpan, 0, 9)
		if readErr != nil {
			return readErr
		}
		if head != "# Lineage" {
			t.Fatalf("expected '# Lineage', got %q", head)
		}

		span1, putErr = fullSpan.Slice(uint32(strings.Index(docText, sec1)), uint32(len(sec1)))
		if putErr != nil {
			return putErr
		}
		span2, putErr = fullSpan.Slice(uint32(strings.Index(docText, sec2)), uint32(len(sec2)))
		if putErr != nil {
			return putErr
		}

		docNode, createErr := tx.CreateNode(latticedb.CreateNodeOptions{
			Labels:     []string{"Doc"},
			Properties: map[string]latticedb.Value{"content": fullSpan},
		})
		if createErr != nil {
			return createErr
		}
		c1, createErr := tx.CreateNode(latticedb.CreateNodeOptions{
			Labels:     []string{"Chunk"},
			Properties: map[string]latticedb.Value{"idx": int64(1), "body": span1},
		})
		if createErr != nil {
			return createErr
		}
		c2, createErr := tx.CreateNode(latticedb.CreateNodeOptions{
			Labels:     []string{"Chunk"},
			Properties: map[string]latticedb.Value{"idx": int64(2), "body": span2, "pieces": []latticedb.Value{span1, span2}},
		})
		if createErr != nil {
			return createErr
		}
		if _, edgeErr := tx.CreateEdge(docNode.ID, c1.ID, "HAS_CHUNK", latticedb.CreateEdgeOptions{}); edgeErr != nil {
			return edgeErr
		}
		if _, edgeErr := tx.CreateEdge(docNode.ID, c2.ID, "HAS_CHUNK", latticedb.CreateEdgeOptions{}); edgeErr != nil {
			return edgeErr
		}

		binSpan, putErr = tx.PutBlob(rawBin, false)
		if putErr != nil {
			return putErr
		}
		binNode, createErr := tx.CreateNode(latticedb.CreateNodeOptions{
			Labels:     []string{"Binary"},
			Properties: map[string]latticedb.Value{"payload": binSpan},
		})
		if createErr != nil {
			return createErr
		}
		binNodeID = binNode.ID
		return nil
	})
	if err != nil {
		t.Fatalf("Update failed: %v", err)
	}

	// Packed LPR1 Cypher query decodes tag 9 into latticedb.Span
	qr, err := db.Query(
		"MATCH (c:Chunk) WHERE c.body @@ 'BLAKE3' "+
			"RETURN c.idx AS idx, c.body AS sp, byte_size(c.body) AS sz, text(c.body) AS txt",
		nil,
	)
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	if len(qr.Rows) != 1 {
		t.Fatalf("expected 1 FTS hit, got %d", len(qr.Rows))
	}
	gotSpan, ok := qr.Rows[0]["sp"].(latticedb.Span)
	if !ok || gotSpan != span1 {
		t.Fatalf("expected Span %+v, got %T (%+v)", span1, qr.Rows[0]["sp"], qr.Rows[0]["sp"])
	}
	if qr.Rows[0]["txt"] != sec1 {
		t.Fatalf("unexpected text: %v", qr.Rows[0]["txt"])
	}

	// Parameterized Span round-trip
	pRes, err := db.Query("RETURN $sp AS sp, text(subspan($sp, 0, 6)) AS prefix", map[string]latticedb.Value{
		"sp": span2,
	})
	if err != nil {
		t.Fatalf("Param query failed: %v", err)
	}
	if pRes.Rows[0]["sp"] != span2 || pRes.Rows[0]["prefix"] != "Ranged" {
		t.Fatalf("unexpected param result: %+v", pRes.Rows[0])
	}

	// Committed ranged reads on DB & property read in View
	sliceTxt, err := db.ReadSpanText(span2, 7, 10)
	if err != nil || sliceTxt != "span reads" {
		t.Fatalf("ReadSpanText failed: got=%q err=%v", sliceTxt, err)
	}
	gotBytes, err := db.ReadSpan(binSpan, 0, math.MaxUint32)
	if err != nil || !bytes.Equal(gotBytes, rawBin) {
		t.Fatalf("ReadSpan binary failed: got=%v err=%v", gotBytes, err)
	}
	err = db.View(func(tx *latticedb.Tx) error {
		v, found, propErr := tx.GetProperty(binNodeID, "payload")
		if propErr != nil {
			return propErr
		}
		if !found || v != binSpan {
			t.Fatalf("expected found=true and %+v, got found=%v val=%+v", binSpan, found, v)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("View failed: %v", err)
	}

	// String CONTAINS on Span must fail naming text()
	if _, badErr := db.Query("MATCH (c:Chunk) WHERE c.body CONTAINS 'BLAKE3' RETURN c", nil); badErr == nil || !strings.Contains(badErr.Error(), "text(") {
		t.Fatalf("expected CONTAINS on Span to fail naming text(), got: %v", badErr)
	}

	if _, gcErr := db.BlobsGC(); gcErr != nil {
		t.Fatalf("BlobsGC failed: %v", gcErr)
	}
}

func TestFTSIdentifiersStemmingAndTrigrams(t *testing.T) {
	db, err := latticedb.Open(":memory:", latticedb.OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer db.Close()

	if err := db.CreateNodeFTSIndex("Symbol", "qname", latticedb.CodeFTSIndexOptions()); err != nil {
		t.Fatalf("CreateNodeFTSIndex(code) failed: %v", err)
	}
	if err := db.CreateNodeFTSIndex("Symbol", "doc"); err != nil {
		t.Fatalf("CreateNodeFTSIndex(default) failed: %v", err)
	}

	err = db.Update(func(tx *latticedb.Tx) error {
		_, e1 := tx.CreateNode(latticedb.CreateNodeOptions{
			Labels: []string{"Symbol"},
			Properties: map[string]latticedb.Value{
				"qname": "api_purchaseorder_2",
				"doc":   "Validate and persist purchase orders",
			},
		})
		if e1 != nil {
			return e1
		}
		_, e2 := tx.CreateNode(latticedb.CreateNodeOptions{
			Labels: []string{"Symbol"},
			Properties: map[string]latticedb.Value{
				"qname": "cord_murder_helper",
				"doc":   "Unrelated trigram collision distractor",
			},
		})
		return e2
	})
	if err != nil {
		t.Fatalf("Update failed: %v", err)
	}

	qr, err := db.Query("MATCH (s:Symbol) WHERE s.qname @@ 'order' AND s.doc @@ 'purchasing' RETURN s.qname AS q", nil)
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	if len(qr.Rows) != 1 || qr.Rows[0]["q"] != "api_purchaseorder_2" {
		t.Fatalf("expected api_purchaseorder_2 only, got %+v", qr.Rows)
	}
}
