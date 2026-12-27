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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// IndexRule configures automatic S3-to-VecDB indexing for a bucket/prefix.
type IndexRule struct {
	ID             string   `json:"id"`
	SourceBucket   string   `json:"source_bucket"`
	Prefix         string   `json:"prefix,omitempty"`
	Extensions     []string `json:"extensions,omitempty"` // empty = all text-like files
	ChunkSize      int      `json:"chunk_size,omitempty"`
	ChunkOverlap   int      `json:"chunk_overlap,omitempty"`
	TenantID       string   `json:"tenant_id,omitempty"`
	Collection     string   `json:"collection,omitempty"`
	Enabled        bool     `json:"enabled"`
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

type RunSummary struct {
	EventsScanned  int    `json:"events_scanned"`
	IndexedObjects int    `json:"indexed_objects"`
	IndexedChunks  int    `json:"indexed_chunks"`
	DeletedObjects int    `json:"deleted_objects"`
	DeletedChunks  int    `json:"deleted_chunks"`
	LastSeq        uint64 `json:"last_seq"`
	SkippedStandby bool   `json:"skipped_standby,omitempty"`
	Errors         int    `json:"errors"`
}

// Service consumes fos-meta /v1/events, fetches objects from fos-gateway,
// chunks + embeds them, and synchronizes vectors & BM25 payloads into vecdb.
type Service struct {
	fosMetaURL    string
	fosGatewayURL string
	fosToken      string
	vecdbURL      string
	vecdbToken    string
	embedder      Embedder
	client        *http.Client

	holderID string
	leaseTTL time.Duration

	mu          sync.Mutex
	rules       map[string]IndexRule
	cursors     map[string]uint64      // ruleID -> last processed event seq
	chunkCounts map[string]int         // ruleID|bucket/key -> last chunk count indexed

	totalEvents  atomic.Uint64
	totalIndexed atomic.Uint64
	totalDeleted atomic.Uint64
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
}

func New(cfg Config) *Service {
	emb := cfg.Embedder
	if emb == nil {
		emb = NewLocalHashEmbedder(64)
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	return &Service{
		fosMetaURL:    strings.TrimRight(cfg.FosMetaURL, "/"),
		fosGatewayURL: strings.TrimRight(cfg.FosGatewayURL, "/"),
		fosToken:      cfg.FosToken,
		vecdbURL:      strings.TrimRight(cfg.VecDBURL, "/"),
		vecdbToken:    cfg.VecDBToken,
		embedder:      emb,
		client:        hc,
		rules:         make(map[string]IndexRule),
		cursors:       make(map[string]uint64),
		chunkCounts:   make(map[string]int),
	}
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
	return nil
}

func (s *Service) DeleteRule(id string) {
	s.mu.Lock()
	delete(s.rules, id)
	delete(s.cursors, id)
	s.mu.Unlock()
}

func (s *Service) ListRules() []IndexRule {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]IndexRule, 0, len(s.rules))
	for _, r := range s.rules {
		out = append(out, r)
	}
	return out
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

		for _, ev := range payload.Events {
			summary.EventsScanned++
			s.totalEvents.Add(1)
			if ev.Bucket != rule.SourceBucket || (rule.Prefix != "" && !strings.HasPrefix(ev.Key, rule.Prefix)) || !matchExtension(ev.Key, rule.Extensions) {
				cursor = ev.Seq
				continue
			}

			objTrackKey := rule.ID + "|" + ev.Bucket + "/" + ev.Key
			switch ev.EventType {
			case "PUT":
				nChunks, idxErr := s.indexObject(ctx, rule, ev, objTrackKey)
				if idxErr != nil {
					summary.Errors++
					s.totalErrors.Add(1)
					break
				}
				cursor = ev.Seq
				summary.IndexedObjects++
				summary.IndexedChunks += nChunks
				s.totalIndexed.Add(uint64(nChunks))
			case "DELETE":
				nDel, delErr := s.deleteObjectVectors(ctx, rule, ev.Bucket, ev.Key, objTrackKey)
				if delErr != nil {
					summary.Errors++
					s.totalErrors.Add(1)
					break
				}
				cursor = ev.Seq
				summary.DeletedObjects++
				summary.DeletedChunks += nDel
				s.totalDeleted.Add(uint64(nDel))
			default:
				cursor = ev.Seq
			}
		}

		s.mu.Lock()
		s.cursors[rule.ID] = cursor
		s.mu.Unlock()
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
	chunks := ChunkText(string(raw), rule.ChunkSize, rule.ChunkOverlap)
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
				"content_type": ev.Object.ContentType,
				"chunk_index":  strconv.Itoa(i),
				"chunk_total":  strconv.Itoa(len(chunks)),
				"body":         ch,
			},
		}
	}
	if err := s.vecdbPutBatch(ctx, rule, items); err != nil {
		return 0, err
	}

	// Clean up stale trailing chunks if an updated object shrank.
	s.mu.Lock()
	prevCount := s.chunkCounts[trackKey]
	s.chunkCounts[trackKey] = len(chunks)
	s.mu.Unlock()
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
		fmt.Fprintf(w, "fos_indexer_errors_total %d\n", s.totalErrors.Load())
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
	return mux
}
