package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/youyou-myheart/fstore-bridge/internal/indexer"
)

func main() {
	listen := flag.String("listen", ":9107", "HTTP listen address")
	fosMeta := flag.String("fos-meta", envOr("FOS_META_URL", "http://127.0.0.1:9101"), "fos-meta base URL")
	fosGW := flag.String("fos-gateway", envOr("FOS_GATEWAY_URL", "http://127.0.0.1:9100"), "fos-gateway base URL")
	fosToken := flag.String("fos-token", os.Getenv("FOS_INTERNAL_TOKEN"), "X-Fos-Internal-Token")
	vecdbURL := flag.String("vecdb", envOr("VECDB_URL", "http://127.0.0.1:8080"), "vecdb HTTP base URL")
	vecdbToken := flag.String("vecdb-token", os.Getenv("VECDB_TOKEN"), "vecdb Bearer token")
	holderID := flag.String("holder-id", os.Getenv("FOS_INDEXER_HOLDER_ID"), "optional HA lease holder ID")
	embedDim := flag.Int("embed-dim", 64, "local hash embedder dimension")
	embedAPI := flag.String("embed-api", os.Getenv("EMBEDDING_API_URL"), "optional OpenAI-compatible embeddings API URL")
	embedKey := flag.String("embed-key", os.Getenv("EMBEDDING_API_KEY"), "optional embedding API key")
	embedModel := flag.String("embed-model", "text-embedding-3-small", "embedding model name")
	poll := flag.Duration("poll", 2*time.Second, "event polling interval")
	flag.Parse()

	var emb indexer.Embedder = indexer.NewLocalHashEmbedder(*embedDim)
	if *embedAPI != "" {
		emb = indexer.NewOpenAIEmbedder(*embedAPI, *embedKey, *embedModel, *embedDim)
	}

	svc := indexer.New(indexer.Config{
		FosMetaURL:    *fosMeta,
		FosGatewayURL: *fosGW,
		FosToken:      *fosToken,
		VecDBURL:      *vecdbURL,
		VecDBToken:    *vecdbToken,
		Embedder:      emb,
	})
	if *holderID != "" {
		svc.EnableLeaderElection(*holderID, 10*time.Second)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	svc.StartLoop(ctx, *poll)

	srv := &http.Server{Addr: *listen, Handler: svc.Handler()}
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()
	log.Printf("fos-indexer listening on %s (fos-meta=%s vecdb=%s)", *listen, *fosMeta, *vecdbURL)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
