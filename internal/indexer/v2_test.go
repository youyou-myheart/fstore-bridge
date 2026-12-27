package indexer

import (
	"bytes"
	"compress/zlib"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func TestChunkDocumentFormats(t *testing.T) {
	// Markdown heading-aware chunking
	md := "# Title\nIntro paragraph.\n## Section One\nFirst section body text.\n## Section Two\nSecond section body text."
	mdChunks := ChunkDocument("guide.md", "text/markdown", []byte(md), 80, 10)
	if len(mdChunks) < 2 || !strings.Contains(mdChunks[1], "## Section") {
		t.Fatalf("markdown heading split failed: %#v", mdChunks)
	}

	// Go code function-boundary chunking
	code := "package foo\n\nfunc Alpha() int {\n\treturn 1\n}\n\nfunc Beta() int {\n\treturn 2\n}\n"
	codeChunks := ChunkDocument("main.go", "text/plain", []byte(code), 80, 10)
	if len(codeChunks) < 2 {
		t.Fatalf("code split failed: %#v", codeChunks)
	}

	// HTML stripping
	htmlDoc := "<html><head><script>alert(1)</script></head><body><h1>Hello &amp; Welcome</h1><p>FStore RAG</p></body></html>"
	htmlChunks := ChunkDocument("page.html", "text/html", []byte(htmlDoc), 128, 16)
	if len(htmlChunks) != 1 || strings.Contains(htmlChunks[0], "alert") || !strings.Contains(htmlChunks[0], "Hello & Welcome") {
		t.Fatalf("html chunk failed: %#v", htmlChunks)
	}

	// PDF FlateDecode stream text extraction
	var zbuf bytes.Buffer
	zw := zlib.NewWriter(&zbuf)
	_, _ = zw.Write([]byte("BT /F1 12 Tf (FStore Erasure Coding Architecture) Tj ET"))
	_ = zw.Close()
	pdf := append([]byte("%PDF-1.4\n1 0 obj\n<< /Filter /FlateDecode >>\nstream\n"), zbuf.Bytes()...)
	pdf = append(pdf, []byte("\nendstream\nendobj\n%%EOF")...)
	pdfChunks := ChunkDocument("spec.pdf", "application/pdf", pdf, 128, 16)
	if len(pdfChunks) != 1 || !strings.Contains(pdfChunks[0], "FStore Erasure Coding Architecture") {
		t.Fatalf("pdf extraction failed: %#v", pdfChunks)
	}
}

func TestDurableStateWorkerPoolAndDLQ(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory()
	defer mem.Close()

	var mu sync.Mutex
	deletedIDs := make(map[string]bool)
	failPoison := atomic.Bool{}
	failPoison.Store(true)

	events := []FosChangeEvent{
		{Seq: 1, EventType: "PUT", Bucket: "docs", Key: "big.txt"},
		{Seq: 2, EventType: "PUT", Bucket: "docs", Key: "poison.txt"},
		{Seq: 3, EventType: "PUT", Bucket: "docs", Key: "good.txt"},
	}

	fosMeta := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		after := uint64(0)
		if v := r.URL.Query().Get("after"); v != "" {
			_ = json.Unmarshal([]byte(v), &after)
		}
		var out []FosChangeEvent
		for _, e := range events {
			if e.Seq > after {
				out = append(out, e)
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"events": out})
	}))
	defer fosMeta.Close()

	fosGW := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "poison.txt") && failPoison.Load() {
			http.Error(w, "corrupt backend", http.StatusInternalServerError)
			return
		}
		if strings.HasSuffix(r.URL.Path, "big.txt") {
			// Generates 3 chunks when chunkSize=32, overlap=4
			_, _ = w.Write([]byte(strings.Repeat("fstore-distributed-chunk-data ", 6)))
			return
		}
		_, _ = w.Write([]byte("healthy document body"))
	}))
	defer fosGW.Close()

	vecdb := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			mu.Lock()
			deletedIDs[r.URL.Path] = true
			mu.Unlock()
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer vecdb.Close()

	// Instance 1 indexes big.txt (multi-chunk) + good.txt while poison.txt goes to DLQ without blocking!
	svc1 := New(Config{
		FosMetaURL:    fosMeta.URL,
		FosGatewayURL: fosGW.URL,
		VecDBURL:      vecdb.URL,
		StateBackend:  mem,
		Workers:       3,
		MaxRetries:    1,
		EnableDLQ:     true,
	})
	if err := svc1.UpsertRule(IndexRule{ID: "r1", SourceBucket: "docs", ChunkSize: 40, ChunkOverlap: 5, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	sum, err := svc1.RunOnce(ctx, 100)
	if err != nil {
		t.Fatal(err)
	}
	if sum.IndexedObjects != 2 || sum.DLQEnqueued != 1 || sum.LastSeq != 3 {
		t.Fatalf("unexpected run summary: %+v", sum)
	}

	// Instance 2 restarts from durable StateBackend! Rule, cursor(3), chunkCounts(big.txt > 1), and DLQ must survive!
	svc2 := New(Config{
		FosMetaURL:    fosMeta.URL,
		FosGatewayURL: fosGW.URL,
		VecDBURL:      vecdb.URL,
		StateBackend:  mem,
		Workers:       3,
	})
	if len(svc2.ListRules()) != 1 || len(svc2.ListDLQ()) != 1 {
		t.Fatalf("durable state not restored: rules=%d dlq=%d", len(svc2.ListRules()), len(svc2.ListDLQ()))
	}

	// Retry DLQ after poison is fixed
	failPoison.Store(false)
	retried, okCount := svc2.RetryDLQ(ctx)
	if retried != 1 || okCount != 1 || len(svc2.ListDLQ()) != 0 {
		t.Fatalf("DLQ retry failed: retried=%d ok=%d rem=%d", retried, okCount, len(svc2.ListDLQ()))
	}

	// Emit DELETE event for big.txt: Instance 2 must delete ALL multi-chunks thanks to persisted chunkCounts!
	mu.Lock()
	events = append(events, FosChangeEvent{Seq: 4, EventType: "DELETE", Bucket: "docs", Key: "big.txt"})
	mu.Unlock()
	sum2, err := svc2.RunOnce(ctx, 100)
	if err != nil {
		t.Fatal(err)
	}
	if sum2.DeletedObjects != 1 || sum2.DeletedChunks < 3 {
		t.Fatalf("expected all chunks of big.txt deleted after restart, got %+v", sum2)
	}
}

func TestOpenAIEmbedderRetryOn429(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if n == 1 {
			http.Error(w, "rate limited", http.StatusTooManyRequests)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": []map[string]any{
				{"index": 0, "embedding": []float32{0.1, 0.2}},
			},
		})
	}))
	defer srv.Close()

	emb := NewOpenAIEmbedder(srv.URL, "k", "m", 2)
	emb.MaxRetries = 2
	vecs, err := emb.Embed(context.Background(), []string{"hello"})
	if err != nil || len(vecs) != 1 || len(vecs[0]) != 2 || calls.Load() != 2 {
		t.Fatalf("retry failed: vecs=%v err=%v calls=%d", vecs, err, calls.Load())
	}
}
