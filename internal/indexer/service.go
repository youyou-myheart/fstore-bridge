package indexer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/httpx"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

// IndexRule configures automatic S3-to-VecDB indexing for a bucket/prefix.
type IndexRule struct {
	ID           string   `json:"id"`
	SourceBucket string   `json:"source_bucket"`
	Prefix       string   `json:"prefix,omitempty"`
	Extensions   []string `json:"extensions,omitempty"` // empty = all text-like files
	ChunkSize    int      `json:"chunk_size,omitempty"`
	ChunkOverlap int      `json:"chunk_overlap,omitempty"`
	TenantID     string   `json:"tenant_id,omitempty"`
	Collection   string   `json:"collection,omitempty"`
	Enabled      bool     `json:"enabled"`
}

// FosChangeEvent mirrors fos/internal/meta.ChangeEvent JSON wire format.
type FosChangeEvent struct {
	Seq          uint64 `json:"seq"`
	EventType    string `json:"event_type"` // "PUT" | "DELETE"
	Bucket       string `json:"bucket"`
	Key          string `json:"key"`
	VersionID    string `json:"version_id,omitempty"`
	TimestampUTC string `json:"timestamp_utc"`
	Object       struct {
		Size        int64             `json:"size"`
		ETag        string            `json:"etag"`
		ContentType string            `json:"content_type"`
		Tags        map[string]string `json:"tags,omitempty"`
	} `json:"object"`
}

// DLQEntry captures an event that failed after exhausting retries so it does not stall the rule cursor.
type DLQEntry struct {
	ID         string         `json:"id"`
	RuleID     string         `json:"rule_id"`
	Event      FosChangeEvent `json:"event"`
	Error      string         `json:"error"`
	Attempts   int            `json:"attempts"`
	FailedAtMS int64          `json:"failed_at_ms"`
}

type RunSummary struct {
	EventsScanned  int    `json:"events_scanned"`
	IndexedObjects int    `json:"indexed_objects"`
	IndexedChunks  int    `json:"indexed_chunks"`
	DeletedObjects int    `json:"deleted_objects"`
	DeletedChunks  int    `json:"deleted_chunks"`
	DLQEnqueued    int    `json:"dlq_enqueued,omitempty"`
	LastSeq        uint64 `json:"last_seq"`
	SkippedStandby bool   `json:"skipped_standby,omitempty"`
	Errors         int    `json:"errors"`
}

// Service consumes fos-meta /v1/events, fetches objects from fos-gateway,
// performs format-aware chunking + embedding via a concurrent worker pool with DLQ,
// persists cursors/rules/chunkCounts in FStore FMeta KV (when configured),
// and synchronizes vectors & BM25 payloads into vecdb.
type Service struct {
	fosMetaURL    string
	fosGatewayURL string
	fosToken      string
	vecdbURL      string
	vecdbToken    string
	embedder      Embedder
	client        *http.Client
	stateGroup    storage.Group // optional durable FMeta KV store
	workers       int
	maxRetries    int
	enableDLQ     bool
	mw            *httpx.Middleware

	holderID string
	leaseTTL time.Duration

	mu          sync.Mutex
	rules       map[string]IndexRule
	cursors     map[string]uint64   // ruleID -> last processed event seq
	chunkCounts map[string]int      // ruleID|bucket/key -> last chunk count indexed
	dlq         map[string]DLQEntry // dlqID -> entry

	reqSeq       atomic.Uint64
	totalEvents  atomic.Uint64
	totalIndexed atomic.Uint64
	totalDeleted atomic.Uint64
	totalDLQ     atomic.Uint64
	totalErrors  atomic.Uint64
}

type Config struct {
	FosMetaURL    string
	FosGatewayURL string
	FosToken      string // optional X-Fos-Internal-Token
	VecDBURL      string
	VecDBToken    string
	Embedder      Embedder
	HTTPClient    *http.Client
	StateBackend  storage.Backend // optional durable FMeta KV backend for rules/cursors/chunkCounts/DLQ
	StateRoute    string          // defaults to "fos-indexer-state"
	Workers         int             // concurrent event processing workers (default 4)
	MaxRetries      int             // per-event retries before failing/DLQ (default 0 in strict mode)
	EnableDLQ       bool            // isolate poison-pill failures to DLQ instead of stalling cursor
	EmbedCacheItems int             // optional LRU embedding cache size (0 = default 4096, <0 = disable)
	HTTPConfig      httpx.Config    // optional auth / rate-limit / metrics config
}

func New(cfg Config) *Service {
	emb := cfg.Embedder
	if emb == nil {
		emb = NewLocalHashEmbedder(64)
	}
	if cfg.EmbedCacheItems >= 0 {
		capN := cfg.EmbedCacheItems
		if capN == 0 {
			capN = 4096
		}
		if _, already := emb.(*CachedEmbedder); !already {
			emb = NewCachedEmbedder(emb, capN)
		}
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	workers := cfg.Workers
	if workers <= 0 {
		workers = 4
	}
	retries := cfg.MaxRetries
	if retries < 0 {
		retries = 0
	}
	if cfg.HTTPConfig.Service == "" {
		cfg.HTTPConfig.Service = "fos_indexer"
	}
	var sg storage.Group
	if cfg.StateBackend != nil {
		route := cfg.StateRoute
		if route == "" {
			route = "fos-indexer-state"
		}
		sg = cfg.StateBackend.Group([]byte(route))
	}
	s := &Service{
		fosMetaURL:    strings.TrimRight(cfg.FosMetaURL, "/"),
		fosGatewayURL: strings.TrimRight(cfg.FosGatewayURL, "/"),
		fosToken:      cfg.FosToken,
		vecdbURL:      strings.TrimRight(cfg.VecDBURL, "/"),
		vecdbToken:    cfg.VecDBToken,
		embedder:      emb,
		client:        hc,
		stateGroup:    sg,
		workers:       workers,
		maxRetries:    retries,
		enableDLQ:     cfg.EnableDLQ,
		mw:            httpx.NewMiddleware(cfg.HTTPConfig),
		rules:         make(map[string]IndexRule),
		cursors:       make(map[string]uint64),
		chunkCounts:   make(map[string]int),
		dlq:           make(map[string]DLQEntry),
	}
	if sg != nil {
		_ = s.ReloadState(context.Background())
	}
	return s
}

func (s *Service) nextStateReq(op string) string {
	return fmt.Sprintf("idx-%s-%d-%d", op, time.Now().UnixNano(), s.reqSeq.Add(1))
}

// ReloadState loads durable rules, cursors, chunk counts, and DLQ entries from FStore FMeta KV.
func (s *Service) ReloadState(ctx context.Context) error {
	if s.stateGroup == nil {
		return nil
	}
	rows, err := s.stateGroup.Scan(ctx, storage.ScanOptions{Limit: 1024})
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, row := range rows {
		k := string(row.Key)
		switch {
		case strings.HasPrefix(k, "rule/"):
			var r IndexRule
			if json.Unmarshal(row.Value, &r) == nil && r.ID != "" {
				s.rules[r.ID] = r
			}
		case strings.HasPrefix(k, "cursor/"):
			id := strings.TrimPrefix(k, "cursor/")
			if v, err := strconv.ParseUint(string(row.Value), 10, 64); err == nil {
				if v > s.cursors[id] {
					s.cursors[id] = v
				}
			}
		case strings.HasPrefix(k, "chunks/"):
			tk := strings.TrimPrefix(k, "chunks/")
			if v, err := strconv.Atoi(string(row.Value)); err == nil {
				s.chunkCounts[tk] = v
			}
		case strings.HasPrefix(k, "dlq/"):
			var d DLQEntry
			if json.Unmarshal(row.Value, &d) == nil && d.ID != "" {
				s.dlq[d.ID] = d
			}
		}
	}
	return nil
}

func (s *Service) persistKV(ctx context.Context, muts ...storage.Mutation) {
	if s.stateGroup == nil || len(muts) == 0 {
		return
	}
	_, _ = s.stateGroup.Write(ctx, s.nextStateReq("kv"), muts)
}

func (s *Service) EnableLeaderElection(holderID string, ttl time.Duration) {
	s.holderID = holderID
	if ttl <= 0 {
		ttl = 10 * time.Second
	}
	s.leaseTTL = ttl
}

func (s *Service) UpsertRule(r IndexRule) error {
	if r.ID == "" || r.SourceBucket == "" {
		return fmt.Errorf("rule id and source_bucket are required")
	}
	if r.ChunkSize <= 0 {
		r.ChunkSize = 512
	}
	if r.ChunkOverlap <= 0 {
		r.ChunkOverlap = 64
	}
	s.mu.Lock()
	s.rules[r.ID] = r
	s.mu.Unlock()
	if raw, err := json.Marshal(r); err == nil {
		s.persistKV(context.Background(), storage.Mutation{Key: []byte("rule/" + r.ID), Value: raw})
	}
	return nil
}

func (s *Service) DeleteRule(id string) {
	s.mu.Lock()
	delete(s.rules, id)
	delete(s.cursors, id)
	s.mu.Unlock()
	s.persistKV(context.Background(),
		storage.Mutation{Key: []byte("rule/" + id), Delete: true},
		storage.Mutation{Key: []byte("cursor/" + id), Delete: true},
	)
}

func (s *Service) ListRules() []IndexRule {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]IndexRule, 0, len(s.rules))
	for _, r := range s.rules {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (s *Service) ListDLQ() []DLQEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]DLQEntry, 0, len(s.dlq))
	for _, d := range s.dlq {
		out = append(out, d)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Event.Seq < out[j].Event.Seq })
	return out
}

func (s *Service) recordDLQ(ctx context.Context, ruleID string, ev FosChangeEvent, attempts int, err error) {
	id := fmt.Sprintf("%s-%d", ruleID, ev.Seq)
	ent := DLQEntry{
		ID:         id,
		RuleID:     ruleID,
		Event:      ev,
		Error:      err.Error(),
		Attempts:   attempts,
		FailedAtMS: time.Now().UnixMilli(),
	}
	s.mu.Lock()
	s.dlq[id] = ent
	s.mu.Unlock()
	s.totalDLQ.Add(1)
	if raw, merr := json.Marshal(ent); merr == nil {
		s.persistKV(ctx, storage.Mutation{Key: []byte("dlq/" + id), Value: raw})
	}
}

// RetryDLQ replays all dead-lettered events and removes any that succeed.
func (s *Service) RetryDLQ(ctx context.Context) (retried int, succeeded int) {
	entries := s.ListDLQ()
	for _, ent := range entries {
		s.mu.Lock()
		rule, ok := s.rules[ent.RuleID]
		s.mu.Unlock()
		if !ok {
			continue
		}
		retried++
		objTrackKey := rule.ID + "|" + ent.Event.Bucket + "/" + ent.Event.Key
		var err error
		switch ent.Event.EventType {
		case "PUT":
			_, err = s.indexObject(ctx, rule, ent.Event, objTrackKey)
		case "DELETE":
			_, err = s.deleteObjectVectors(ctx, rule, ent.Event.Bucket, ent.Event.Key, objTrackKey)
		}
		if err == nil {
			succeeded++
			s.mu.Lock()
			delete(s.dlq, ent.ID)
			s.mu.Unlock()
			s.persistKV(ctx, storage.Mutation{Key: []byte("dlq/" + ent.ID), Delete: true})
		}
	}
	return retried, succeeded
}

func (s *Service) doFosReq(req *http.Request) (*http.Response, error) {
	if s.fosToken != "" {
		req.Header.Set("X-Fos-Internal-Token", s.fosToken)
	}
	return s.client.Do(req)
}

func (s *Service) acquireLease(ctx context.Context) (bool, error) {
	if s.holderID == "" {
		return true, nil
	}
	body, _ := json.Marshal(map[string]any{
		"name":      "fos-indexer-leader",
		"holder_id": s.holderID,
		"ttl_ms":    s.leaseTTL.Milliseconds(),
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.fosMetaURL+"/v1/leases/acquire", bytes.NewReader(body))
	if err != nil {
		return false, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.doFosReq(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusConflict {
		return false, nil
	}
	if resp.StatusCode >= 300 {
		return false, fmt.Errorf("lease acquire HTTP %d", resp.StatusCode)
	}
	var out struct {
		Acquired bool `json:"acquired"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return true, nil
	}
	return out.Acquired, nil
}

func matchExtension(key string, exts []string) bool {
	if len(exts) == 0 {
		return true
	}
	ext := strings.ToLower(filepath.Ext(key))
	for _, e := range exts {
		if strings.ToLower(e) == ext {
			return true
		}
	}
	return false
}

func chunkRecordID(ruleID, bucket, key string, idx int) string {
	return fmt.Sprintf("fos:%s:%s:%s#c%04d", ruleID, bucket, key, idx)
}

func (s *Service) processEventWithRetry(ctx context.Context, rule IndexRule, ev FosChangeEvent) (indexedObjs, indexedChunks, delObjs, delChunks int, dlq bool, err error) {
	objTrackKey := rule.ID + "|" + ev.Bucket + "/" + ev.Key
	attempts := s.maxRetries + 1
	for attempt := 1; attempt <= attempts; attempt++ {
		if attempt > 1 {
			backoff := time.Duration(25*(1<<(attempt-2))) * time.Millisecond
			select {
			case <-ctx.Done():
				return 0, 0, 0, 0, false, ctx.Err()
			case <-time.After(backoff):
			}
		}
		switch ev.EventType {
		case "PUT":
			n, ierr := s.indexObject(ctx, rule, ev, objTrackKey)
			if ierr == nil {
				return 1, n, 0, 0, false, nil
			}
			err = ierr
		case "DELETE":
			n, derr := s.deleteObjectVectors(ctx, rule, ev.Bucket, ev.Key, objTrackKey)
			if derr == nil {
				return 0, 0, 1, n, false, nil
			}
			err = derr
		default:
			return 0, 0, 0, 0, false, nil
		}
	}
	if s.enableDLQ {
		s.recordDLQ(ctx, rule.ID, ev, attempts, err)
		return 0, 0, 0, 0, true, err
	}
	return 0, 0, 0, 0, false, err
}

func (s *Service) RunOnce(ctx context.Context, limit int) (RunSummary, error) {
	ok, err := s.acquireLease(ctx)
	if err != nil {
		return RunSummary{}, err
	}
	if !ok {
		return RunSummary{SkippedStandby: true}, nil
	}
	if limit <= 0 {
		limit = 256
	}
	rules := s.ListRules()
	var summary RunSummary

	for _, rule := range rules {
		if !rule.Enabled {
			continue
		}
		s.mu.Lock()
		cursor := s.cursors[rule.ID]
		s.mu.Unlock()

		evURL := fmt.Sprintf("%s/v1/events?after=%d&limit=%d", s.fosMetaURL, cursor, limit)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, evURL, nil)
		if err != nil {
			summary.Errors++
			s.totalErrors.Add(1)
			continue
		}
		resp, err := s.doFosReq(req)
		if err != nil || resp.StatusCode >= 300 {
			if resp != nil {
				_ = resp.Body.Close()
			}
			summary.Errors++
			s.totalErrors.Add(1)
			continue
		}
		var payload struct {
			Events []FosChangeEvent `json:"events"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&payload)
		_ = resp.Body.Close()

		if len(payload.Events) == 0 {
			continue
		}

		// Partition matching events by object key so updates to the same key remain strictly ordered,
		// while distinct objects run concurrently across the worker pool!
		var matched []FosChangeEvent
		maxSeq := cursor
		for _, ev := range payload.Events {
			summary.EventsScanned++
			s.totalEvents.Add(1)
			if ev.Seq > maxSeq {
				maxSeq = ev.Seq
			}
			if ev.Bucket != rule.SourceBucket || (rule.Prefix != "" && !strings.HasPrefix(ev.Key, rule.Prefix)) || !matchExtension(ev.Key, rule.Extensions) {
				continue
			}
			matched = append(matched, ev)
		}

		if len(matched) > 0 {
			// Group by key to preserve per-object PUT/DELETE ordering across concurrent workers.
			byKey := make(map[string][]FosChangeEvent)
			var keyOrder []string
			for _, ev := range matched {
				k := ev.Bucket + "/" + ev.Key
				if _, exists := byKey[k]; !exists {
					keyOrder = append(keyOrder, k)
				}
				byKey[k] = append(byKey[k], ev)
			}

			nWorkers := s.workers
			if nWorkers > len(keyOrder) {
				nWorkers = len(keyOrder)
			}
			jobCh := make(chan []FosChangeEvent, len(keyOrder))
			for _, k := range keyOrder {
				jobCh <- byKey[k]
			}
			close(jobCh)

			var sumMu sync.Mutex
			var minFailedSeq uint64
			var wg sync.WaitGroup
			for w := 0; w < nWorkers; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for evs := range jobCh {
						for _, ev := range evs {
							ioObj, ioCh, doObj, doCh, dlq, perr := s.processEventWithRetry(ctx, rule, ev)
							sumMu.Lock()
							if perr != nil {
								summary.Errors++
								s.totalErrors.Add(1)
								if dlq {
									summary.DLQEnqueued++
								} else if minFailedSeq == 0 || ev.Seq < minFailedSeq {
									minFailedSeq = ev.Seq
								}
							} else {
								summary.IndexedObjects += ioObj
								summary.IndexedChunks += ioCh
								summary.DeletedObjects += doObj
								summary.DeletedChunks += doCh
								s.totalIndexed.Add(uint64(ioCh))
								s.totalDeleted.Add(uint64(doCh))
							}
							sumMu.Unlock()
							if perr != nil && !dlq {
								break
							}
						}
					}
				}()
			}
			wg.Wait()
			if minFailedSeq > 0 {
				// Strict mode: hold cursor strictly before the lowest failed seq so it retries next cycle.
				if minFailedSeq-1 < maxSeq {
					maxSeq = minFailedSeq - 1
				}
			}
		}

		// Advance durable cursor watermark (poison-pill events were isolated to DLQ).
		cursor = maxSeq
		s.mu.Lock()
		s.cursors[rule.ID] = cursor
		s.mu.Unlock()
		s.persistKV(ctx, storage.Mutation{
			Key:   []byte("cursor/" + rule.ID),
			Value: []byte(strconv.FormatUint(cursor, 10)),
		})
		if cursor > summary.LastSeq {
			summary.LastSeq = cursor
		}
	}
	return summary, nil
}

func (s *Service) indexObject(ctx context.Context, rule IndexRule, ev FosChangeEvent, trackKey string) (int, error) {
	objURL := fmt.Sprintf("%s/%s/%s", s.fosGatewayURL, url.PathEscape(ev.Bucket), ev.Key)
	greq, err := http.NewRequestWithContext(ctx, http.MethodGet, objURL, nil)
	if err != nil {
		return 0, err
	}
	gresp, err := s.doFosReq(greq)
	if err != nil {
		return 0, err
	}
	defer gresp.Body.Close()
	if gresp.StatusCode == http.StatusNotFound {
		return 0, nil
	}
	if gresp.StatusCode >= 300 {
		return 0, fmt.Errorf("fetch s3 object HTTP %d", gresp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(gresp.Body, 16<<20))
	if err != nil {
		return 0, err
	}
	ct := ev.Object.ContentType
	if ct == "" {
		ct = gresp.Header.Get("Content-Type")
	}
	chunks := ChunkDocument(ev.Key, ct, raw, rule.ChunkSize, rule.ChunkOverlap)
	if len(chunks) == 0 {
		return 0, nil
	}
	vecs, err := s.embedder.Embed(ctx, chunks)
	if err != nil {
		return 0, err
	}

	items := make([]map[string]any, len(chunks))
	for i, ch := range chunks {
		recID := chunkRecordID(rule.ID, ev.Bucket, ev.Key, i)
		items[i] = map[string]any{
			"id":         recID,
			"vector":     vecs[i],
			"request_id": fmt.Sprintf("fosidx-%s-%d-%d", rule.ID, ev.Seq, i),
			"payload": map[string]string{
				"source":       "fos",
				"rule_id":      rule.ID,
				"bucket":       ev.Bucket,
				"key":          ev.Key,
				"version_id":   ev.VersionID,
				"etag":         ev.Object.ETag,
				"content_type": ct,
				"chunk_index":  strconv.Itoa(i),
				"chunk_total":  strconv.Itoa(len(chunks)),
				"body":         ch,
			},
		}
	}
	if err := s.vecdbPutBatch(ctx, rule, items); err != nil {
		return 0, err
	}

	s.mu.Lock()
	prevCount := s.chunkCounts[trackKey]
	s.chunkCounts[trackKey] = len(chunks)
	s.mu.Unlock()
	s.persistKV(ctx, storage.Mutation{
		Key:   []byte("chunks/" + trackKey),
		Value: []byte(strconv.Itoa(len(chunks))),
	})
	for i := len(chunks); i < prevCount; i++ {
		_ = s.vecdbDelete(ctx, rule, chunkRecordID(rule.ID, ev.Bucket, ev.Key, i), fmt.Sprintf("fosidx-trim-%d-%d", ev.Seq, i))
	}
	return len(chunks), nil
}

func (s *Service) deleteObjectVectors(ctx context.Context, rule IndexRule, bucket, key, trackKey string) (int, error) {
	s.mu.Lock()
	prevCount := s.chunkCounts[trackKey]
	delete(s.chunkCounts, trackKey)
	s.mu.Unlock()
	s.persistKV(ctx, storage.Mutation{Key: []byte("chunks/" + trackKey), Delete: true})
	if prevCount == 0 {
		prevCount = 1
	}
	deleted := 0
	for i := 0; i < prevCount; i++ {
		recID := chunkRecordID(rule.ID, bucket, key, i)
		if err := s.vecdbDelete(ctx, rule, recID, fmt.Sprintf("fosidx-del-%d-%d", time.Now().UnixNano(), i)); err != nil {
			return deleted, err
		}
		deleted++
	}
	return deleted, nil
}

func (s *Service) vecdbHeaders(req *http.Request, rule IndexRule) {
	req.Header.Set("Content-Type", "application/json")
	if s.vecdbToken != "" {
		req.Header.Set("Authorization", "Bearer "+s.vecdbToken)
	}
	if rule.TenantID != "" {
		req.Header.Set("X-Tenant-ID", rule.TenantID)
	}
	if rule.Collection != "" {
		req.Header.Set("X-Collection", rule.Collection)
	}
}

func (s *Service) vecdbPutBatch(ctx context.Context, rule IndexRule, items []map[string]any) error {
	body, err := json.Marshal(map[string]any{"items": items})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.vecdbURL+"/v1/records:batch", bytes.NewReader(body))
	if err != nil {
		return err
	}
	s.vecdbHeaders(req, rule)
	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("vecdb batch HTTP %d: %s", resp.StatusCode, string(raw))
	}
	return nil
}

func (s *Service) vecdbDelete(ctx context.Context, rule IndexRule, recID, reqID string) error {
	body, _ := json.Marshal(map[string]string{"request_id": reqID})
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, s.vecdbURL+"/v1/records/"+url.PathEscape(recID), bytes.NewReader(body))
	if err != nil {
		return err
	}
	s.vecdbHeaders(req, rule)
	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil
	}
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("vecdb delete HTTP %d: %s", resp.StatusCode, string(raw))
	}
	return nil
}

// Search proxies a natural-language query into vecdb Hybrid (Vector + BM25 RRF) search.
func (s *Service) Search(ctx context.Context, rule IndexRule, query string, k int) ([]byte, error) {
	if k <= 0 {
		k = 5
	}
	vecs, err := s.embedder.Embed(ctx, []string{query})
	if err != nil {
		return nil, err
	}
	body, _ := json.Marshal(map[string]any{
		"vector":       vecs[0],
		"query_text":   query,
		"k":            k,
		"hybrid_alpha": 0.5,
		"rrf_k":        60,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.vecdbURL+"/v1/search", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	s.vecdbHeaders(req, rule)
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("vecdb search HTTP %d: %s", resp.StatusCode, string(raw))
	}
	return raw, nil
}

func (s *Service) StartLoop(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 2 * time.Second
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_, _ = s.RunOnce(ctx, 256)
			}
		}
	}()
}

func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok","service":"fos-indexer"}`))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ready":true}`))
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		fmt.Fprintf(w, "fos_indexer_events_scanned_total %d\n", s.totalEvents.Load())
		fmt.Fprintf(w, "fos_indexer_chunks_indexed_total %d\n", s.totalIndexed.Load())
		fmt.Fprintf(w, "fos_indexer_chunks_deleted_total %d\n", s.totalDeleted.Load())
		fmt.Fprintf(w, "fos_indexer_dlq_enqueued_total %d\n", s.totalDLQ.Load())
		fmt.Fprintf(w, "fos_indexer_errors_total %d\n", s.totalErrors.Load())
		s.mw.WritePrometheusMetrics(w)
	})
	mux.HandleFunc("GET /v1/rules", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"rules": s.ListRules()})
	})
	mux.HandleFunc("POST /v1/rules", func(w http.ResponseWriter, r *http.Request) {
		var rule IndexRule
		if err := json.NewDecoder(r.Body).Decode(&rule); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := s.UpsertRule(rule); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(rule)
	})
	mux.HandleFunc("DELETE /v1/rules/{id}", func(w http.ResponseWriter, r *http.Request) {
		s.DeleteRule(r.PathValue("id"))
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /v1/dlq", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"entries": s.ListDLQ()})
	})
	mux.HandleFunc("POST /v1/dlq/retry", func(w http.ResponseWriter, r *http.Request) {
		retried, ok := s.RetryDLQ(r.Context())
		_ = json.NewEncoder(w).Encode(map[string]any{"retried": retried, "succeeded": ok})
	})
	mux.HandleFunc("POST /v1/index/run-once", func(w http.ResponseWriter, r *http.Request) {
		sum, err := s.RunOnce(r.Context(), 256)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		_ = json.NewEncoder(w).Encode(sum)
	})
	mux.HandleFunc("POST /v1/search", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Query      string `json:"query"`
			K          int    `json:"k"`
			TenantID   string `json:"tenant_id,omitempty"`
			Collection string `json:"collection,omitempty"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Query == "" {
			http.Error(w, "query is required", http.StatusBadRequest)
			return
		}
		raw, err := s.Search(r.Context(), IndexRule{TenantID: req.TenantID, Collection: req.Collection}, req.Query, req.K)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(raw)
	})
	mux.HandleFunc("POST /v1/rag/query", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Query      string `json:"query"`
			K          int    `json:"k"`
			TenantID   string `json:"tenant_id,omitempty"`
			Collection string `json:"collection,omitempty"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Query == "" {
			http.Error(w, "query is required", http.StatusBadRequest)
			return
		}
		resp, err := s.RAGQuery(r.Context(), IndexRule{TenantID: req.TenantID, Collection: req.Collection}, req.Query, req.K)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	})
	return s.mw.Wrap(mux)
}
