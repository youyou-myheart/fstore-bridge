package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/youyou-myheart/fstore-bridge/internal/indexer"
	"github.com/youyou-myheart/fstore-rsm/pkg/httpx"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func main() {
	listen := flag.String("listen", ":9107", "HTTP listen address")
	fosMeta := flag.String("fos-meta", envOr("FOS_META_URL", "http://127.0.0.1:9101"), "fos-meta base URL")
	fosGW := flag.String("fos-gateway", envOr("FOS_GATEWAY_URL", "http://127.0.0.1:9100"), "fos-gateway base URL")
	fosToken := flag.String("fos-token", os.Getenv("FOS_INTERNAL_TOKEN"), "X-Fos-Internal-Token")
	vecdbURL := flag.String("vecdb", envOr("VECDB_URL", "http://127.0.0.1:8080"), "vecdb HTTP base URL")
	vecdbToken := flag.String("vecdb-token", os.Getenv("VECDB_TOKEN"), "vecdb Bearer token")
	holderID := flag.String("holder-id", os.Getenv("FOS_INDEXER_HOLDER_ID"), "optional HA lease holder ID")
	master := flag.String("fstore-master", os.Getenv("FSTORE_MASTER"), "optional FStore FMaster for durable cursor/rule state")
	hotPool := flag.String("fstore-hot-pool", os.Getenv("FSTORE_HOT_POOL"), "FStore hot pool name for durable state")
	workers := flag.Int("workers", 4, "concurrent indexing worker count")
	retries := flag.Int("max-retries", 2, "max per-event retries before DLQ")
	enableDLQ := flag.Bool("enable-dlq", true, "isolate failed poison-pill events to DLQ instead of stalling cursor")
	embedDim := flag.Int("embed-dim", 64, "local hash embedder dimension")
	embedAPI := flag.String("embed-api", os.Getenv("EMBEDDING_API_URL"), "optional OpenAI-compatible embeddings API URL")
	embedKey := flag.String("embed-key", os.Getenv("EMBEDDING_API_KEY"), "optional embedding API key")
	embedModel := flag.String("embed-model", "text-embedding-3-small", "embedding model name")
	poll := flag.Duration("poll", 2*time.Second, "event polling interval")
	authToken := flag.String("auth-token", os.Getenv("API_AUTH_TOKEN"), "optional Bearer/API-Key auth token")
	rateRPS := flag.Float64("rate-limit-rps", 0, "optional per-tenant RPS rate limit (0=disabled)")
	tlsCert := flag.String("tls-cert", "", "optional TLS cert file")
	tlsKey := flag.String("tls-key", "", "optional TLS key file")
	flag.Parse()

	var stateBackend storage.Backend
	if *master != "" && *hotPool != "" {
		var err error
		stateBackend, err = storage.OpenFStore(storage.FStoreOptions{Master: *master, HotPool: *hotPool})
		if err != nil {
			log.Fatalf("open fstore state backend: %v", err)
		}
		defer stateBackend.Close()
	}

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
		StateBackend:  stateBackend,
		Workers:       *workers,
		MaxRetries:    *retries,
		EnableDLQ:     *enableDLQ,
		HTTPConfig: httpx.Config{
			Service:      "fos_indexer",
			AuthToken:    *authToken,
			RateLimitRPS: *rateRPS,
		},
	})
	if *holderID != "" {
		svc.EnableLeaderElection(*holderID, 10*time.Second)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	svc.StartLoop(ctx, *poll)

	log.Printf("fos-indexer listening on %s (fos-meta=%s vecdb=%s workers=%d durable=%v)",
		*listen, *fosMeta, *vecdbURL, *workers, stateBackend != nil)
	if err := httpx.ListenAndServe(ctx, *listen, svc.Handler(), *tlsCert, *tlsKey); err != nil {
		log.Fatal(err)
	}
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
