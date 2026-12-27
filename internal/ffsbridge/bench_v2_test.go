package ffsbridge

import "testing"

func BenchmarkFFSProtobufCodec(b *testing.B) {
	ino := FFSInode{
		Ino:          1024,
		FileType:     "REGULAR",
		Mode:         0o444,
		Nlink:        1,
		Size:         64 << 20,
		ParentIno:    100,
		Immutable:    true,
		MtimeNS:      1700000000000000000,
		SourceBucket: "datasets",
		SourceKey:    "train/shard-0001.parquet",
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		raw := MarshalInodePB(ino)
		if _, err := UnmarshalInode(raw); err != nil {
			b.Fatal(err)
		}
	}
}
