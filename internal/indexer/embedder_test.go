package indexer_test

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/youyou-myheart/fstore-bridge/internal/indexer"
)

func cosine(a, b []float32) float64 {
	var dot float64
	for i := range a {
		dot += float64(a[i]) * float64(b[i])
	}
	return dot
}

func TestEmbedderAndChunkTextUnit(t *testing.T) {
	// 1. ChunkText overlapping split & Unicode CJK safety.
	chunks := indexer.ChunkText("一二三四五六七八九十甲乙丙丁戊己庚辛", 6, 2)
	if len(chunks) < 3 {
		t.Fatalf("expected >=3 overlapping CJK chunks, got %v", chunks)
	}
	if empty := indexer.ChunkText("   ", 10, 2); len(empty) != 0 {
		t.Fatalf("expected empty chunks for whitespace, got %v", empty)
	}

	// 2. LocalHashEmbedder unit norm & lexical similarity preservation.
	emb := indexer.NewLocalHashEmbedder(128)
	vecs, err := emb.Embed(context.Background(), []string{
		"FStore Paxos erasure coding storage",
		"FStore Paxos storage engine",
		"banana apple orange recipe",
	})
	if err != nil || len(vecs) != 3 {
		t.Fatalf("embed failed: len=%d err=%v", len(vecs), err)
	}
	for i, v := range vecs {
		norm := math.Sqrt(cosine(v, v))
		if math.Abs(norm-1.0) > 1e-4 {
			t.Fatalf("vec[%d] not L2 normalized: norm=%f", i, norm)
		}
	}
	simRelated := cosine(vecs[0], vecs[1])
	simUnrelated := cosine(vecs[0], vecs[2])
	if simRelated <= simUnrelated {
		t.Fatalf("expected related similarity (%f) > unrelated (%f)", simRelated, simUnrelated)
	}

	// 3. OpenAIEmbedder mock HTTP round-trip.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": []map[string]any{{"index": 0, "embedding": []float32{0.5, 0.5}}},
		})
	}))
	defer srv.Close()
	oai := indexer.NewOpenAIEmbedder(srv.URL, "sk-test", "m1", 2)
	ov, err := oai.Embed(context.Background(), []string{"hello"})
	if err != nil || len(ov) != 1 || len(ov[0]) != 2 {
		t.Fatalf("OpenAIEmbedder failed: %v %v", ov, err)
	}
}
