package embedding_test

import (
	"bytes"
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"testing"

	latticedb "github.com/jeffhajewski/latticedb/bindings/go"
	"github.com/jeffhajewski/latticedb/bindings/go/embedding"
)

func writeSyntheticBertGGUF(t *testing.T, path string) {
	t.Helper()
	vocab := []string{
		"[PAD]",
		"[UNK]",
		"[CLS]",
		"[SEP]",
		"\u2581hello",
		"\u2581world",
		"\u2581graph",
		"\u2581vector",
	}
	type spec struct {
		name string
		dims []uint64
	}
	specs := []spec{
		{"token_embd.weight", []uint64{8, uint64(len(vocab))}},
		{"position_embd.weight", []uint64{8, 16}},
		{"token_types.weight", []uint64{8, 2}},
		{"token_embd_norm.weight", []uint64{8}},
		{"token_embd_norm.bias", []uint64{8}},
		{"blk.0.attn_q.weight", []uint64{8, 8}},
		{"blk.0.attn_q.bias", []uint64{8}},
		{"blk.0.attn_k.weight", []uint64{8, 8}},
		{"blk.0.attn_k.bias", []uint64{8}},
		{"blk.0.attn_v.weight", []uint64{8, 8}},
		{"blk.0.attn_v.bias", []uint64{8}},
		{"blk.0.attn_output.weight", []uint64{8, 8}},
		{"blk.0.attn_output.bias", []uint64{8}},
		{"blk.0.attn_output_norm.weight", []uint64{8}},
		{"blk.0.attn_output_norm.bias", []uint64{8}},
		{"blk.0.ffn_up.weight", []uint64{8, 16}},
		{"blk.0.ffn_up.bias", []uint64{16}},
		{"blk.0.ffn_down.weight", []uint64{16, 8}},
		{"blk.0.ffn_down.bias", []uint64{8}},
		{"blk.0.layer_output_norm.weight", []uint64{8}},
		{"blk.0.layer_output_norm.bias", []uint64{8}},
	}

	var hdr bytes.Buffer
	wU32 := func(v uint32) { _ = binary.Write(&hdr, binary.LittleEndian, v) }
	wU64 := func(v uint64) { _ = binary.Write(&hdr, binary.LittleEndian, v) }
	wF32 := func(v float32) { _ = binary.Write(&hdr, binary.LittleEndian, v) }
	wStr := func(s string) {
		wU64(uint64(len(s)))
		hdr.WriteString(s)
	}
	kvStr := func(k, v string) {
		wStr(k)
		wU32(8)
		wStr(v)
	}
	kvU32 := func(k string, v uint32) {
		wStr(k)
		wU32(4)
		wU32(v)
	}
	kvF32 := func(k string, v float32) {
		wStr(k)
		wU32(6)
		wF32(v)
	}

	hdr.WriteString("GGUF")
	wU32(3)
	wU64(uint64(len(specs)))
	wU64(14)

	kvStr("general.architecture", "bert")
	kvStr("general.name", "go-synthetic-bert")
	kvU32("bert.block_count", 1)
	kvU32("bert.context_length", 16)
	kvU32("bert.embedding_length", 8)
	kvU32("bert.feed_forward_length", 16)
	kvU32("bert.attention.head_count", 2)
	kvF32("bert.attention.layer_norm_epsilon", 1e-12)
	kvU32("bert.pooling_type", 1)
	kvU32("tokenizer.ggml.cls_token_id", 2)
	kvU32("tokenizer.ggml.seperator_token_id", 3)
	kvU32("tokenizer.ggml.unknown_token_id", 1)
	kvU32("tokenizer.ggml.padding_token_id", 0)

	wStr("tokenizer.ggml.tokens")
	wU32(9)
	wU32(8)
	wU64(uint64(len(vocab)))
	for _, tok := range vocab {
		wStr(tok)
	}

	var data bytes.Buffer
	for sIdx, sp := range specs {
		for data.Len()%32 != 0 {
			data.WriteByte(0)
		}
		relOff := uint64(data.Len())
		wStr(sp.name)
		wU32(uint32(len(sp.dims)))
		count := 1
		for _, d := range sp.dims {
			wU64(d)
			count *= int(d)
		}
		wU32(0) // F32
		wU64(relOff)

		isNormW := len(sp.name) >= 11 && sp.name[len(sp.name)-11:] == "norm.weight"
		isBias := len(sp.name) >= 5 && sp.name[len(sp.name)-5:] == ".bias"
		for k := 0; k < count; k++ {
			var val float32
			if isNormW {
				val = 1.0
			} else if isBias {
				val = 0.0
			} else {
				val = float32(0.05 * math.Sin(float64(sIdx*37+k)))
			}
			_ = binary.Write(&data, binary.LittleEndian, val)
		}
	}

	for hdr.Len()%32 != 0 {
		hdr.WriteByte(0)
	}
	hdr.Write(data.Bytes())
	if err := os.WriteFile(path, hdr.Bytes(), 0o600); err != nil {
		t.Fatalf("write synthetic gguf: %v", err)
	}
}

func TestNativeEmbedAndCypherEmbed(t *testing.T) {
	ggufPath := filepath.Join(t.TempDir(), "synthetic_bert.gguf")
	writeSyntheticBertGGUF(t, ggufPath)

	info, err := embedding.NativeInfo(ggufPath, false)
	if err != nil {
		t.Fatalf("NativeInfo: %v", err)
	}
	if info.Dimensions != 8 {
		t.Fatalf("expected 8 dimensions, got %d", info.Dimensions)
	}
	if info.Path != ggufPath {
		t.Fatalf("expected path %q, got %q", ggufPath, info.Path)
	}

	vec, err := embedding.Native("hello world", ggufPath)
	if err != nil {
		t.Fatalf("Native: %v", err)
	}
	if len(vec) != 8 {
		t.Fatalf("expected vector len 8, got %d", len(vec))
	}

	batch, err := embedding.NativeBatch([]string{"hello world", "graph vector"}, ggufPath)
	if err != nil {
		t.Fatalf("NativeBatch: %v", err)
	}
	if len(batch) != 2 {
		t.Fatalf("expected 2 vectors, got %d", len(batch))
	}
	for i := range vec {
		if math.Abs(float64(vec[i]-batch[0][i])) > 1e-5 {
			t.Fatalf("batch[0][%d] = %f != single %f", i, batch[0][i], vec[i])
		}
	}

	db, err := latticedb.Open(":memory:", latticedb.OpenOptions{
		Create:           true,
		EnableVector:     true,
		VectorDimensions: 8,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	params := map[string]any{"m": ggufPath}
	if _, err := db.Query("CREATE (d:Doc {title: 'hello'}) SET d.embedding = embed('hello world', $m)", params); err != nil {
		t.Fatalf("CREATE hello: %v", err)
	}
	if _, err := db.Query("CREATE (d:Doc {title: 'graph'}) SET d.embedding = embed('graph vector', $m)", params); err != nil {
		t.Fatalf("CREATE graph: %v", err)
	}

	res, err := db.Query(
		"MATCH (d:Doc) WHERE d.embedding <=> embed('hello world', $m) < 0.5 "+
			"RETURN d.title AS t, d.embedding <=> embed('hello world', $m) AS dist ORDER BY dist LIMIT 1",
		params,
	)
	if err != nil {
		t.Fatalf("MATCH <=> embed(): %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0]["t"] != "hello" {
		t.Fatalf("unexpected rows: %+v", res.Rows)
	}
}
