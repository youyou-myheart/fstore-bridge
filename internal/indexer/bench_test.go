package indexer_test

import (
	"context"
	"strings"
	"testing"

	"github.com/youyou-myheart/fstore-bridge/internal/indexer"
)

func BenchmarkLocalHashEmbedder(b *testing.B) {
	emb := indexer.NewLocalHashEmbedder(128)
	doc := strings.Repeat("FStore distributed Paxos FHA erasure coding vector search high throughput AI data lake ", 20)
	texts := []string{doc, doc, doc, doc}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := emb.Embed(ctx, texts); err != nil {
			b.Fatal(err)
		}
	}
}
