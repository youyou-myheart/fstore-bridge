package ffsbridge

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func TestProtobufEncodingDistributedInoAllocatorAndRefCount(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory()
	defer mem.Close()

	payload := []byte("zero-copy-protobuf-verified-payload-for-ffs-clients")
	seqID, err := mem.PutImmutableBlob(ctx, storage.TierHot, "obj-pb", "req-pb", payload)
	if err != nil {
		t.Fatal(err)
	}

	// Two independent Bridge instances sharing the same FMeta backend must NEVER collide on Inodes!
	b1 := New(mem, Options{MetaFormat: FormatProtobuf})
	b2 := New(mem, Options{MetaFormat: FormatProtobuf})

	obj1 := FosObjectMeta{
		Bucket:  "datasets",
		Key:     "train/shard1.bin",
		Size:    int64(len(payload)),
		Extents: []FosBlobExtent{{BlobID: strconv.FormatUint(seqID, 10), Offset: 0, Length: int64(len(payload))}},
	}
	obj2 := FosObjectMeta{
		Bucket:  "datasets",
		Key:     "train/shard2.bin",
		Size:    int64(len(payload)),
		Extents: []FosBlobExtent{{BlobID: strconv.FormatUint(seqID, 10), Offset: 0, Length: int64(len(payload))}},
	}

	ino1, _, err := b1.ProjectObjectToFFS(ctx, "lake", obj1)
	if err != nil {
		t.Fatal(err)
	}
	ino2, _, err := b2.ProjectObjectToFFS(ctx, "lake", obj2)
	if err != nil {
		t.Fatal(err)
	}
	if ino1.Ino == ino2.Ino {
		t.Fatalf("inode collision across bridge instances: both got %d", ino1.Ino)
	}

	// Verify raw FMeta value is genuine Protobuf (not JSON starting with '{')
	rawAttr, ok, err := mem.Group([]byte("ino:" + be64(ino1.Ino))).Get(ctx, []byte("attr"))
	if err != nil || !ok || len(rawAttr) == 0 || rawAttr[0] == '{' {
		t.Fatalf("expected binary protobuf InodeAttrPB, got %q", string(rawAttr))
	}

	// Both files reference the same Blob -> RefCount must be 2
	rc, err := b1.BlobRefCount(ctx, storage.TierHot, seqID)
	if err != nil || rc != 2 {
		t.Fatalf("expected blob refcount=2, got %d err=%v", rc, err)
	}

	// Zero-copy read via b2 on file projected by b1 (Protobuf decode path)
	got, err := b2.ReadFileZeroCopy(ctx, "/lake/train/shard1.bin", 0, 0)
	if err != nil || string(got) != string(payload) {
		t.Fatalf("protobuf zero-copy read failed: got=%q err=%v", string(got), err)
	}

	// Unproject shard1 -> RefCount drops to 1 and file is gone
	if err := b1.UnprojectPath(ctx, "/lake/train/shard1.bin"); err != nil {
		t.Fatal(err)
	}
	rc, _ = b1.BlobRefCount(ctx, storage.TierHot, seqID)
	if rc != 1 {
		t.Fatalf("expected refcount=1 after unproject, got %d", rc)
	}
	if _, err := b1.ResolvePath(ctx, "/lake/train/shard1.bin"); err == nil {
		t.Fatalf("expected unprojected file to return ErrNotFound")
	}
}

func TestContinuousFosEventMirrorSync(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory()
	defer mem.Close()

	data := []byte("live-mirrored-s3-object")
	seqID, err := mem.PutImmutableBlob(ctx, storage.TierHot, "live-blob", "req-live", data)
	if err != nil {
		t.Fatal(err)
	}
	objMeta := FosObjectMeta{
		Bucket:  "ai",
		Key:     "models/w.bin",
		Size:    int64(len(data)),
		Extents: []FosBlobExtent{{BlobID: strconv.FormatUint(seqID, 10), Offset: 0, Length: int64(len(data))}},
	}

	phase := 1
	mockFos := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/events" {
			if phase == 1 {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"events": []map[string]any{{"seq": 1, "event_type": "PUT", "bucket": "ai", "key": "models/w.bin"}},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"events": []map[string]any{{"seq": 2, "event_type": "DELETE", "bucket": "ai", "key": "models/w.bin"}},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(objMeta)
	}))
	defer mockFos.Close()

	b := New(mem)
	lastSeq, proj, unproj, err := b.SyncFosEventsOnce(ctx, mockFos.URL, "", "mirror", "ai", 0)
	if err != nil || lastSeq != 1 || proj != 1 || unproj != 0 {
		t.Fatalf("phase1 sync mismatch: seq=%d proj=%d unproj=%d err=%v", lastSeq, proj, unproj, err)
	}
	got, err := b.ReadFileZeroCopy(ctx, "/mirror/models/w.bin", 0, 0)
	if err != nil || string(got) != string(data) {
		t.Fatalf("mirrored read failed: %q err=%v", string(got), err)
	}

	phase = 2
	lastSeq, proj, unproj, err = b.SyncFosEventsOnce(ctx, mockFos.URL, "", "mirror", "ai", lastSeq)
	if err != nil || lastSeq != 2 || unproj != 1 {
		t.Fatalf("phase2 sync mismatch: seq=%d proj=%d unproj=%d err=%v", lastSeq, proj, unproj, err)
	}
	rc, _ := b.BlobRefCount(ctx, storage.TierHot, seqID)
	if rc != 0 {
		t.Fatalf("expected refcount=0 after DELETE mirror sync, got %d", rc)
	}
}
