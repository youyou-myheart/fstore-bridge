package ffsbridge_test

import (
	"bytes"
	"context"
	"strconv"
	"testing"

	"github.com/youyou-myheart/fstore-bridge/internal/ffsbridge"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func TestFosToFFSAndReverseZeroCopyProjection(t *testing.T) {
	ctx := context.Background()
	// Small chunk size (1024 B) so our test blob spans multiple FStore Chunks.
	backend := storage.NewMemory(storage.MemoryOptions{ChunkMaxSize: 1024, EnableCold: true})
	defer backend.Close()

	// Simulate fos storing a 3000-byte packed/multipart dataset directly in FStore Frozen Blobs.
	part1 := bytes.Repeat([]byte("A"), 1500)
	part2 := bytes.Repeat([]byte("B"), 1500)
	blob1, err := backend.PutImmutableBlob(ctx, storage.TierHot, "fos-part-1", "r1", part1)
	if err != nil {
		t.Fatal(err)
	}
	blob2, err := backend.PutImmutableBlob(ctx, storage.TierHot, "fos-part-2", "r2", part2)
	if err != nil {
		t.Fatal(err)
	}

	s3Obj := ffsbridge.FosObjectMeta{
		Bucket:       "ai-datasets",
		Key:          "imagenet/train/shard-000.tar",
		Size:         3000,
		ETag:         "etag-3000",
		StorageClass: "STANDARD",
		Extents: []ffsbridge.FosBlobExtent{
			{BlobID: strconv.FormatUint(blob1, 10), Offset: 0, Length: 1500},
			{BlobID: strconv.FormatUint(blob2, 10), Offset: 0, Length: 1500},
		},
	}

	bridge := ffsbridge.New(backend)
	ino, exts, err := bridge.ProjectObjectToFFS(ctx, "/s3/ai-datasets", s3Obj)
	if err != nil {
		t.Fatalf("ProjectObjectToFFS: %v", err)
	}
	if !ino.Immutable || ino.Size != 3000 || len(exts) < 2 {
		t.Fatalf("unexpected projected inode=%+v exts=%d", ino, len(exts))
	}

	// Verify directory listing.
	entries, err := bridge.ListDir(ctx, "/s3/ai-datasets/imagenet/train")
	if err != nil || len(entries) != 1 || entries[0] != "shard-000.tar" {
		t.Fatalf("ListDir got %v err=%v", entries, err)
	}

	// Verify zero-copy full & cross-chunk range read directly from FStore Frozen Chunks.
	full, err := bridge.ReadFileZeroCopy(ctx, "/s3/ai-datasets/imagenet/train/shard-000.tar", 0, 0)
	if err != nil {
		t.Fatalf("ReadFileZeroCopy full: %v", err)
	}
	want := append(append([]byte(nil), part1...), part2...)
	if !bytes.Equal(full, want) {
		t.Fatalf("full read mismatch: got %d bytes want %d", len(full), len(want))
	}

	mid, err := bridge.ReadFileZeroCopy(ctx, "/s3/ai-datasets/imagenet/train/shard-000.tar", 1490, 20)
	if err != nil {
		t.Fatalf("ReadFileZeroCopy cross-extent: %v", err)
	}
	if string(mid) != "AAAAAAAAAABBBBBBBBBB" {
		t.Fatalf("cross-extent slice mismatch: got %q", string(mid))
	}

	// Reverse export: FFS file -> fos ObjectMeta with 0 bytes copied.
	exported, err := bridge.ExportFFSToFosObject(ctx, "/s3/ai-datasets/imagenet/train/shard-000.tar", "exported-bkt", "weights/shard-000.tar")
	if err != nil {
		t.Fatalf("ExportFFSToFosObject: %v", err)
	}
	if exported.Size != 3000 || len(exported.Extents) != len(exts) {
		t.Fatalf("unexpected exported object: %+v", exported)
	}

	stats := bridge.Stats()
	if stats.DataBytesCopied != 0 || stats.ProjectedFiles != 1 || stats.ExportedObjects != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}
