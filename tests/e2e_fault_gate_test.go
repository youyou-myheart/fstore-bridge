package tests_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/youyou-myheart/fstore-bridge/internal/ffsbridge"
	"github.com/youyou-myheart/fstore-bridge/internal/indexer"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

// TestE2EBridgeHTTPHandlers verifies end-to-end HTTP APIs for both fos-ffs-bridge and fos-indexer.
func TestE2EBridgeHTTPHandlers(t *testing.T) {
	ctx := context.Background()
	backend := storage.NewMemory(storage.MemoryOptions{ChunkMaxSize: 1024, EnableCold: true})
	defer backend.Close()

	blobID, err := backend.PutImmutableBlob(ctx, storage.TierHot, "e2e-b", "e2e-b", []byte("0123456789ABCDEF"))
	if err != nil {
		t.Fatal(err)
	}
	bridge := ffsbridge.New(backend)
	srv := httptest.NewServer(bridge.Handler())
	defer srv.Close()

	// Project via HTTP POST /v1/project/fos-to-ffs
	projBody, _ := json.Marshal(map[string]any{
		"mount_prefix": "/s3/bkt",
		"object": ffsbridge.FosObjectMeta{
			Bucket: "bkt", Key: "dir/file.bin", Size: 16,
			Extents: []ffsbridge.FosBlobExtent{{BlobID: strconv.FormatUint(blobID, 10), Offset: 0, Length: 16}},
		},
	})
	resp, err := http.Post(srv.URL+"/v1/project/fos-to-ffs", "application/json", bytes.NewReader(projBody))
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("project HTTP: resp=%v err=%v", resp, err)
	}
	resp.Body.Close()

	// Zero-copy read via HTTP GET /v1/ffs/read
	r2, err := http.Get(srv.URL + "/v1/ffs/read?path=/s3/bkt/dir/file.bin&offset=4&length=8")
	if err != nil || r2.StatusCode != 200 {
		t.Fatalf("read HTTP: resp=%v err=%v", r2, err)
	}
	var got bytes.Buffer
	_, _ = got.ReadFrom(r2.Body)
	r2.Body.Close()
	if got.String() != "456789AB" {
		t.Fatalf("unexpected HTTP zero-copy slice: %q", got.String())
	}

	// Reverse export via HTTP POST /v1/export/ffs-to-fos
	expBody, _ := json.Marshal(map[string]string{
		"ffs_path": "/s3/bkt/dir/file.bin", "dest_bucket": "out", "dest_key": "copy.bin",
	})
	r3, err := http.Post(srv.URL+"/v1/export/ffs-to-fos", "application/json", bytes.NewReader(expBody))
	if err != nil || r3.StatusCode != 200 {
		t.Fatalf("export HTTP: resp=%v err=%v", r3, err)
	}
	r3.Body.Close()
}

// TestFaultIndexerRetryAndStandbyLease ensures failed vecdb writes do NOT advance event cursor
// and standby nodes skip processing when lease is held by another leader.
func TestFaultIndexerRetryAndStandbyLease(t *testing.T) {
	var failVecDB atomic.Bool
	failVecDB.Store(true)
	var leaseHeld atomic.Bool

	fosSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/leases/acquire":
			if leaseHeld.Load() {
				w.WriteHeader(http.StatusConflict)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"acquired": true})
		case "/v1/events":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"events": []indexer.FosChangeEvent{
					{Seq: 1, EventType: "PUT", Bucket: "b", Key: "a.md"},
				},
			})
		default:
			_, _ = w.Write([]byte("fault recovery document content"))
		}
	}))
	defer fosSrv.Close()

	var indexedCount atomic.Int32
	vecSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failVecDB.Load() {
			http.Error(w, "vecdb unavailable", http.StatusServiceUnavailable)
			return
		}
		indexedCount.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer vecSrv.Close()

	svc := indexer.New(indexer.Config{
		FosMetaURL: fosSrv.URL, FosGatewayURL: fosSrv.URL, VecDBURL: vecSrv.URL,
	})
	svc.EnableLeaderElection("idx-1", 5*time.Second)
	_ = svc.UpsertRule(indexer.IndexRule{ID: "r1", SourceBucket: "b", Enabled: true})

	ctx := context.Background()
	// 1. Standby skip when lease held elsewhere.
	leaseHeld.Store(true)
	sum0, err := svc.RunOnce(ctx, 10)
	if err != nil || !sum0.SkippedStandby {
		t.Fatalf("expected standby skip, got %+v err=%v", sum0, err)
	}
	leaseHeld.Store(false)

	// 2. VecDB 503 outage -> error counted, cursor NOT advanced.
	sum1, err := svc.RunOnce(ctx, 10)
	if err != nil || sum1.Errors != 1 || sum1.LastSeq != 0 {
		t.Fatalf("expected failed run with cursor=0, got %+v err=%v", sum1, err)
	}

	// 3. Heal VecDB -> retry succeeds and advances cursor to 1.
	failVecDB.Store(false)
	sum2, err := svc.RunOnce(ctx, 10)
	if err != nil || sum2.IndexedObjects != 1 || sum2.LastSeq != 1 || indexedCount.Load() != 1 {
		t.Fatalf("expected clean retry recovery, got %+v err=%v", sum2, err)
	}
}

// TestAcceptanceGateBridge verifies zero-copy invariant, 0 FMeta KV RPCs on cached reads, and embedder speed.
func TestAcceptanceGateBridge(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory(storage.MemoryOptions{ChunkMaxSize: 64 << 10, EnableCold: true})
	fb := storage.NewFaultBackend(mem)
	defer fb.Close()

	data := bytes.Repeat([]byte("Z"), 8192)
	blobID, err := fb.PutImmutableBlob(ctx, storage.TierHot, "gate-b", "gate-b", data)
	if err != nil {
		t.Fatal(err)
	}
	bridge := ffsbridge.New(fb)
	_, _, err = bridge.ProjectObjectToFFS(ctx, "/s3/gate", ffsbridge.FosObjectMeta{
		Bucket: "gate", Key: "tensor.bin", Size: int64(len(data)),
		Extents: []ffsbridge.FosBlobExtent{{BlobID: strconv.FormatUint(blobID, 10), Offset: 0, Length: int64(len(data))}},
	})
	if err != nil {
		t.Fatal(err)
	}

	fb.ResetCounts()
	for i := 0; i < 200; i++ {
		out, err := bridge.ReadFileZeroCopy(ctx, "/s3/gate/tensor.bin", 0, 4096)
		if err != nil || len(out) != 4096 {
			t.Fatalf("read %d failed: %v", i, err)
		}
	}
	// Gate 1: Immutable metadata cache must perform 0 FMeta Get/Scan RPCs on hot reads!
	if fb.Count("Get") != 0 || fb.Count("Scan") != 0 {
		t.Fatalf("GATE FAIL: expected 0 FMeta Get/Scan RPCs on cached immutable read, got Get=%d Scan=%d",
			fb.Count("Get"), fb.Count("Scan"))
	}
	// Gate 2: Zero bytes copied on metadata projection.
	if bridge.Stats().DataBytesCopied != 0 {
		t.Fatalf("GATE FAIL: DataBytesCopied=%d want 0", bridge.Stats().DataBytesCopied)
	}
	// Gate 3: Embedder speed >= 10,000 docs/sec.
	emb := indexer.NewLocalHashEmbedder(128)
	docs := []string{"FStore distributed storage Paxos Reed Solomon AI vector search"}
	start := time.Now()
	for i := 0; i < 2000; i++ {
		if _, err := emb.Embed(ctx, docs); err != nil {
			t.Fatal(err)
		}
	}
	rate := 2000.0 / time.Since(start).Seconds()
	if rate < 10000 {
		t.Fatalf("GATE FAIL: embedder %.0f docs/s < 10000 docs/s", rate)
	}
	t.Logf("ACCEPTANCE GATE PASS: 0 FMeta RPCs on 200 cached reads, 0 bytes copied, embedder %.0f docs/s", rate)
}
