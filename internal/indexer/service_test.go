package indexer_test

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/youyou-myheart/fstore-bridge/internal/indexer"
)

func TestFosIndexerEndToEndPutSearchUpdateDelete(t *testing.T) {
	var mu sync.Mutex
	objects := map[string]string{
		"docs/fstore-guide.md": "FStore provides 5-replica Paxos FHA consensus and Reed-Solomon erasure coding for AI data lakes.",
		"docs/k8s-ops.md":      "Kubernetes Helm charts manage stateless gateway deployments with HPA autoscaling.",
	}
	events := []indexer.FosChangeEvent{
		{Seq: 1, EventType: "PUT", Bucket: "knowledge", Key: "docs/fstore-guide.md"},
		{Seq: 2, EventType: "PUT", Bucket: "knowledge", Key: "docs/k8s-ops.md"},
	}

	// Mock fos-meta + fos-gateway.
	fosSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Path == "/v1/leases/acquire" {
			_ = json.NewEncoder(w).Encode(map[string]any{"acquired": true})
			return
		}
		if r.URL.Path == "/v1/events" {
			after := r.URL.Query().Get("after")
			var filtered []indexer.FosChangeEvent
			for _, ev := range events {
				if after == "" || after == "0" || (after == "2" && ev.Seq > 2) {
					filtered = append(filtered, ev)
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"events": filtered})
			return
		}
		key := strings.TrimPrefix(r.URL.Path, "/knowledge/")
		body, ok := objects[key]
		if !ok {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(body))
	}))
	defer fosSrv.Close()

	// Mock vecdb HTTP server storing vectors & doing cosine search.
	type vecRec struct {
		ID      string            `json:"id"`
		Vector  []float32         `json:"vector"`
		Payload map[string]string `json:"payload"`
	}
	vecStore := map[string]vecRec{}
	vecdbSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/records:batch":
			var req struct {
				Items []vecRec `json:"items"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			for _, it := range req.Items {
				vecStore[it.ID] = it
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"count": len(req.Items)})
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v1/records/"):
			id, _ := url.PathUnescape(strings.TrimPrefix(r.URL.Path, "/v1/records/"))
			delete(vecStore, id)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/search":
			var req struct {
				Vector []float32 `json:"vector"`
				K      int       `json:"k"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			bestID := ""
			bestScore := -2.0
			var bestPayload map[string]string
			for _, rec := range vecStore {
				var dot float64
				for i := range req.Vector {
					if i < len(rec.Vector) {
						dot += float64(req.Vector[i]) * float64(rec.Vector[i])
					}
				}
				if dot > bestScore {
					bestScore = dot
					bestID = rec.ID
					bestPayload = rec.Payload
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"hits": []map[string]any{{"id": bestID, "score": math.Round(bestScore*1000) / 1000, "payload": bestPayload}},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer vecdbSrv.Close()

	svc := indexer.New(indexer.Config{
		FosMetaURL:    fosSrv.URL,
		FosGatewayURL: fosSrv.URL,
		VecDBURL:      vecdbSrv.URL,
		VecDBToken:    "test-token",
		Embedder:      indexer.NewLocalHashEmbedder(64),
	})
	svc.EnableLeaderElection("indexer-1", 0)
	rule := indexer.IndexRule{
		ID:           "kb-md",
		SourceBucket: "knowledge",
		Prefix:       "docs/",
		Extensions:   []string{".md"},
		ChunkSize:    128,
		ChunkOverlap: 16,
		TenantID:     "acme",
		Collection:   "rag",
		Enabled:      true,
	}
	if err := svc.UpsertRule(rule); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	sum, err := svc.RunOnce(ctx, 100)
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if sum.IndexedObjects != 2 || sum.IndexedChunks < 2 || sum.Errors != 0 {
		t.Fatalf("unexpected summary: %+v", sum)
	}

	// Verify semantic search finds the FStore document first!
	rawSearch, err := svc.Search(ctx, rule, "FStore Paxos erasure coding", 1)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if !strings.Contains(string(rawSearch), "fstore-guide.md") {
		t.Fatalf("expected fstore-guide.md in search result, got %s", string(rawSearch))
	}

	// Emit DELETE event for k8s-ops.md and verify removal from vecdb.
	mu.Lock()
	events = append(events, indexer.FosChangeEvent{Seq: 3, EventType: "DELETE", Bucket: "knowledge", Key: "docs/k8s-ops.md"})
	mu.Unlock()

	sum2, err := svc.RunOnce(ctx, 100)
	if err != nil {
		t.Fatalf("RunOnce delete: %v", err)
	}
	if sum2.DeletedObjects != 1 || sum2.DeletedChunks < 1 {
		t.Fatalf("expected delete summary, got %+v", sum2)
	}
	mu.Lock()
	defer mu.Unlock()
	for id := range vecStore {
		if strings.Contains(id, "k8s-ops.md") {
			t.Fatalf("stale vector %s was not deleted", id)
		}
	}
}
