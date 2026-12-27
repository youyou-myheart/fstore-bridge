//go:build fstore

package ffsbridge_test

import (
	"bytes"
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/youyou-myheart/fstore-bridge/internal/ffsbridge"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func TestLiveFStoreFosToFFSZeroCopy(t *testing.T) {
	master := os.Getenv("FSTORE_MASTER")
	hotPool := os.Getenv("FSTORE_HOT_POOL")
	if master == "" || hotPool == "" {
		t.Skip("set FSTORE_MASTER and FSTORE_HOT_POOL to run live FStore zero-copy bridge test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	backend, err := storage.OpenFStore(storage.FStoreOptions{
		Master:   master,
		HotPool:  hotPool,
		ColdPool: os.Getenv("FSTORE_COLD_POOL"),
		Timeout:  10 * time.Second,
	})
	if err != nil {
		t.Fatalf("OpenFStore: %v", err)
	}
	defer backend.Close()

	// Write two real Frozen Blobs into live FStore FServers.
	payload1 := bytes.Repeat([]byte("FSTORE-ZERO-COPY-A|"), 100)
	payload2 := bytes.Repeat([]byte("FSTORE-ZERO-COPY-B|"), 100)
	b1, err := backend.PutImmutableBlob(ctx, storage.TierHot, "bridge-live-1", "bridge-live-1", payload1)
	if err != nil {
		t.Fatalf("PutImmutableBlob 1: %v", err)
	}
	b2, err := backend.PutImmutableBlob(ctx, storage.TierHot, "bridge-live-2", "bridge-live-2", payload2)
	if err != nil {
		t.Fatalf("PutImmutableBlob 2: %v", err)
	}

	bridge := ffsbridge.New(backend)
	obj := ffsbridge.FosObjectMeta{
		Bucket:       "train-bucket",
		Key:          "checkpoints/step-1000.bin",
		Size:         int64(len(payload1) + len(payload2)),
		ETag:         "live-etag",
		StorageClass: "STANDARD",
		Extents: []ffsbridge.FosBlobExtent{
			{BlobID: strconv.FormatUint(b1, 10), Offset: 0, Length: int64(len(payload1))},
			{BlobID: strconv.FormatUint(b2, 10), Offset: 0, Length: int64(len(payload2))},
		},
	}

	ino, exts, err := bridge.ProjectObjectToFFS(ctx, "/s3/train-bucket", obj)
	if err != nil {
		t.Fatalf("ProjectObjectToFFS: %v", err)
	}
	if !ino.Immutable || len(exts) < 2 {
		t.Fatalf("unexpected projected inode=%+v exts=%d", ino, len(exts))
	}

	got, err := bridge.ReadFileZeroCopy(ctx, "/s3/train-bucket/checkpoints/step-1000.bin", 0, 0)
	if err != nil {
		t.Fatalf("ReadFileZeroCopy: %v", err)
	}
	want := append(append([]byte(nil), payload1...), payload2...)
	if !bytes.Equal(got, want) {
		t.Fatalf("zero-copy read mismatch on real FStore: got %d bytes want %d", len(got), len(want))
	}

	exported, err := bridge.ExportFFSToFosObject(ctx, "/s3/train-bucket/checkpoints/step-1000.bin", "out-bkt", "step-1000.bin")
	if err != nil {
		t.Fatalf("ExportFFSToFosObject: %v", err)
	}
	if exported.Size != obj.Size || bridge.Stats().DataBytesCopied != 0 {
		t.Fatalf("unexpected export=%+v stats=%+v", exported, bridge.Stats())
	}
	t.Logf("PASS live FStore fos<->FFS zero-copy projection & read (%d bytes mapped, 0 bytes copied)", obj.Size)
}
