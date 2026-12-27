package ffsbridge_test

import (
	"bytes"
	"context"
	"strconv"
	"testing"

	"github.com/youyou-myheart/fstore-bridge/internal/ffsbridge"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func BenchmarkZeroCopyReadProjectedFile(b *testing.B) {
	ctx := context.Background()
	backend := storage.NewMemory(storage.MemoryOptions{ChunkMaxSize: 64 << 10, EnableCold: true})
	defer backend.Close()

	data := bytes.Repeat([]byte("0123456789abcdef"), 1024) // 16 KiB
	blobID, err := backend.PutImmutableBlob(ctx, storage.TierHot, "bench-blob", "bench-blob", data)
	if err != nil {
		b.Fatal(err)
	}
	bridge := ffsbridge.New(backend)
	_, _, err = bridge.ProjectObjectToFFS(ctx, "/s3/bench", ffsbridge.FosObjectMeta{
		Bucket: "bench", Key: "dataset/shard-0.bin", Size: int64(len(data)),
		Extents: []ffsbridge.FosBlobExtent{{BlobID: strconv.FormatUint(blobID, 10), Offset: 0, Length: int64(len(data))}},
	})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := bridge.ReadFileZeroCopy(ctx, "/s3/bench/dataset/shard-0.bin", 1024, 4096)
		if err != nil || len(out) != 4096 {
			b.Fatalf("read failed: len=%d err=%v", len(out), err)
		}
	}
}
