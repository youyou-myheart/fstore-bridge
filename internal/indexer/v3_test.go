package indexer

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

type countingEmbedder struct {
	inner Embedder
	calls atomic.Int32
	items atomic.Int32
}

func (c *countingEmbedder) Dim() int { return c.inner.Dim() }
func (c *countingEmbedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	c.calls.Add(1)
	c.items.Add(int32(len(texts)))
	return c.inner.Embed(ctx, texts)
}

func TestCachedEmbedderAndRAGCitationReranking(t *testing.T) {
	ctx := context.Background()
	ce := &countingEmbedder{inner: NewLocalHashEmbedder(16)}
	cached := NewCachedEmbedder(ce, 64)

	v1, err := cached.Embed(ctx, []string{"chunk-a", "chunk-b"})
	if err != nil || len(v1) != 2 || ce.items.Load() != 2 {
		t.Fatalf("first embed failed: err=%v items=%d", err, ce.items.Load())
	}
	// Re-embed chunk-a (cached) + chunk-c (miss): only 1 new item computed!
	v2, err := cached.Embed(ctx, []string{"chunk-a", "chunk-c"})
	if err != nil || len(v2) != 2 || ce.items.Load() != 3 || cached.Stats().Hits != 1 {
		t.Fatalf("cache reuse failed: items=%d stats=%+v", ce.items.Load(), cached.Stats())
	}

	// Mock vecdb returning 3 hits (including a duplicate and a lexically stronger second hit)
	vecdb := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"results": []map[string]any{
				{"id": "rec-1", "score": 0.72, "payload": map[string]string{"bucket": "docs", "key": "a.md", "chunk_index": "0", "body": "general storage intro"}},
				{"id": "rec-2", "score": 0.70, "payload": map[string]string{"bucket": "docs", "key": "ec.md", "chunk_index": "2", "body": "FStore Reed-Solomon erasure coding reduces cold storage cost"}},
				{"id": "rec-dup", "score": 0.69, "payload": map[string]string{"bucket": "docs", "key": "ec.md", "chunk_index": "2", "body": "FStore Reed-Solomon erasure coding reduces cold storage cost"}},
			},
		})
	}))
	defer vecdb.Close()

	svc := New(Config{VecDBURL: vecdb.URL})
	rag, err := svc.RAGQuery(ctx, IndexRule{}, "FStore erasure coding", 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(rag.Citations) != 2 {
		t.Fatalf("expected 2 deduplicated citations, got %d", len(rag.Citations))
	}
	// Lexical overlap boosts ec.md above a.md!
	if rag.Citations[0].Key != "ec.md" || rag.Citations[0].Rank != 1 {
		t.Fatalf("expected ec.md ranked #1 after reranking, got %+v", rag.Citations[0])
	}
	if !strings.Contains(rag.ContextText, "[1] s3://docs/ec.md#chunk-2") {
		t.Fatalf("unexpected context text: %q", rag.ContextText)
	}
}
