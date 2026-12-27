package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/youyou-myheart/fstore-bridge/internal/ffsbridge"
	"github.com/youyou-myheart/fstore-rsm/pkg/httpx"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func main() {
	listen := flag.String("listen", ":9108", "HTTP listen address")
	master := flag.String("fstore-master", os.Getenv("FSTORE_MASTER"), "FStore FMaster endpoint (empty = memory backend)")
	hotPool := flag.String("fstore-hot-pool", os.Getenv("FSTORE_HOT_POOL"), "FStore hot pool name")
	coldPool := flag.String("fstore-cold-pool", os.Getenv("FSTORE_COLD_POOL"), "optional FStore cold EC pool name")
	metaFormat := flag.String("meta-format", "protobuf", "FFS metadata wire format: protobuf | json")
	fosMeta := flag.String("fos-meta", os.Getenv("FOS_META_URL"), "optional fos-meta URL for continuous S3->FFS live mirror sync")
	fosToken := flag.String("fos-token", os.Getenv("FOS_INTERNAL_TOKEN"), "X-Fos-Internal-Token")
	syncBucket := flag.String("sync-bucket", "", "optional bucket filter for continuous S3->FFS mirror")
	syncPrefix := flag.String("sync-mount", "s3-mirror", "FFS mount prefix for continuous S3->FFS mirror")
	syncPoll := flag.Duration("sync-poll", 2*time.Second, "continuous S3->FFS mirror poll interval")
	authToken := flag.String("auth-token", os.Getenv("API_AUTH_TOKEN"), "optional Bearer/API-Key auth token")
	rateRPS := flag.Float64("rate-limit-rps", 0, "optional per-tenant RPS rate limit (0=disabled)")
	tlsCert := flag.String("tls-cert", "", "optional TLS cert file")
	tlsKey := flag.String("tls-key", "", "optional TLS key file")
	flag.Parse()

	var backend storage.Backend
	var err error
	if *master != "" {
		backend, err = storage.OpenFStore(storage.FStoreOptions{
			Master:   *master,
			HotPool:  *hotPool,
			ColdPool: *coldPool,
		})
		if err != nil {
			log.Fatalf("open fstore backend: %v", err)
		}
	} else {
		backend = storage.NewMemory()
	}
	defer backend.Close()

	fmtOpt := ffsbridge.FormatProtobuf
	if *metaFormat == "json" {
		fmtOpt = ffsbridge.FormatJSON
	}
	bridge := ffsbridge.New(backend, ffsbridge.Options{
		MetaFormat: fmtOpt,
		HTTPConfig: httpx.Config{
			Service:      "fos_ffs_bridge",
			AuthToken:    *authToken,
			RateLimitRPS: *rateRPS,
		},
	})
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if *fosMeta != "" {
		go func() {
			var seq uint64
			t := time.NewTicker(*syncPoll)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					next, _, _, err := bridge.SyncFosEventsOnce(ctx, *fosMeta, *fosToken, *syncPrefix, *syncBucket, seq)
					if err == nil {
						seq = next
					}
				}
			}
		}()
	}

	log.Printf("fos-ffs-bridge listening on %s (fstore-master=%q format=%s)", *listen, *master, fmtOpt)
	if err := httpx.ListenAndServe(ctx, *listen, bridge.Handler(), *tlsCert, *tlsKey); err != nil {
		log.Fatal(err)
	}
}
