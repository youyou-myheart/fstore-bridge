package ffsbridge

import (
	"context"
	"testing"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func TestFFSInlineFileAndShardedDirectorySupport(t *testing.T) {
	ctx := context.Background()
	mem := storage.NewMemory()
	defer mem.Close()

	b := New(mem, Options{MetaFormat: FormatProtobuf})
	if err := b.EnsureRoot(ctx); err != nil {
		t.Fatal(err)
	}

	// Simulate a sharded FFS directory (DirShardCount=4) containing a LAYOUT_INLINE small file (<=4KiB)!
	dirIno := uint64(500)
	dirAttr := FFSInode{Ino: dirIno, FileType: "DIRECTORY", Mode: 0o755, Nlink: 2, ParentIno: RootIno, DirShardCount: 4}
	_, _ = b.inoGroup(dirIno).Write(ctx, "sd-attr", []storage.Mutation{{Key: []byte("attr"), Value: MarshalInodePB(dirAttr)}})
	_, _ = b.dirBucketGroup(RootIno, 0).Write(ctx, "sd-de", []storage.Mutation{{Key: []byte("d/sharded"), Value: MarshalDentryPB(FFSDentry{ChildIno: dirIno, FileType: "DIRECTORY"})}})

	fileIno := uint64(501)
	inlineBody := []byte("tiny-ffs-inline-config-yaml=true")
	fileAttr := FFSInode{Ino: fileIno, FileType: "REGULAR", Mode: 0o444, Nlink: 1, Size: uint64(len(inlineBody)), ParentIno: dirIno, Immutable: true, Inline: true}
	_, _ = b.inoGroup(fileIno).Write(ctx, "in-attr", []storage.Mutation{
		{Key: []byte("attr"), Value: MarshalInodePB(fileAttr)},
		{Key: []byte("inline"), Value: inlineBody},
	})
	bucket := dirHashBucket("config.yaml", 4)
	_, _ = b.dirBucketGroup(dirIno, bucket).Write(ctx, "in-de", []storage.Mutation{
		{Key: []byte("d/config.yaml"), Value: MarshalDentryPB(FFSDentry{ChildIno: fileIno, FileType: "REGULAR"})},
	})

	entries, err := b.ListDir(ctx, "/sharded")
	if err != nil || len(entries) != 1 || entries[0] != "config.yaml" {
		t.Fatalf("sharded dir ListDir failed: entries=%v err=%v", entries, err)
	}
	got, err := b.ReadFileZeroCopy(ctx, "/sharded/config.yaml", 0, 0)
	if err != nil || string(got) != string(inlineBody) {
		t.Fatalf("FFS inline read failed: got=%q err=%v", string(got), err)
	}
}
