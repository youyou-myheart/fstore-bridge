package indexer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/youyou-myheart/fstore-rsm/pkg/lru"
)

// CachedEmbedder wraps any Embedder with an O(1) SHA-256 content-addressed LRU cache
// so unchanged chunks during document updates skip redundant Embedding API calls.
type CachedEmbedder struct {
	inner Embedder
	cache *lru.Cache[string, []float32]
}

func NewCachedEmbedder(inner Embedder, maxItems int) *CachedEmbedder {
	if maxItems <= 0 {
		maxItems = 4096
	}
	return &CachedEmbedder{
		inner: inner,
		cache: lru.New[string, []float32](maxItems, 0),
	}
}

func (c *CachedEmbedder) Dim() int         { return c.inner.Dim() }
func (c *CachedEmbedder) Stats() lru.Stats { return c.cache.Stats() }

func textCacheKey(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:16])
}

func (c *CachedEmbedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	if len(texts) == 0 {
		return nil, nil
	}
	out := make([][]float32, len(texts))
	var missIdx []int
	var missTexts []string
	var missKeys []string

	for i, t := range texts {
		k := textCacheKey(t)
		if v, ok := c.cache.Get(k); ok {
			out[i] = v
		} else {
			missIdx = append(missIdx, i)
			missTexts = append(missTexts, t)
			missKeys = append(missKeys, k)
		}
	}
	if len(missTexts) == 0 {
		return out, nil
	}
	computed, err := c.inner.Embed(ctx, missTexts)
	if err != nil {
		return nil, err
	}
	for j, idx := range missIdx {
		if j < len(computed) {
			out[idx] = computed[j]
			c.cache.Put(missKeys[j], computed[j], int64(len(computed[j])*4+32))
		}
	}
	return out, nil
}

// RAGCitation is a reranked, source-attributed retrieval chunk ready for LLM grounding.
type RAGCitation struct {
	Rank        int     `json:"rank"`
	RecordID    string  `json:"record_id"`
	Bucket      string  `json:"bucket"`
	Key         string  `json:"key"`
	ChunkIndex  int     `json:"chunk_index"`
	VectorScore float64 `json:"vector_score"`
	FinalScore  float64 `json:"final_score"`
	Snippet     string  `json:"snippet"`
}

// RAGResponse contains reranked citations plus an assembled grounded context prompt block.
type RAGResponse struct {
	Query       string        `json:"query"`
	Citations   []RAGCitation `json:"citations"`
	ContextText string        `json:"context_text"`
}

func queryTerms(q string) []string {
	fields := strings.Fields(strings.ToLower(q))
	seen := make(map[string]bool, len(fields))
	var out []string
	for _, f := range fields {
		f = strings.Trim(f, ".,!?;:\"'()[]{}")
		if len(f) >= 2 && !seen[f] {
			seen[f] = true
			out = append(out, f)
		}
	}
	return out
}

func lexicalOverlapBoost(queryTerms []string, body string) float64 {
	if len(queryTerms) == 0 || body == "" {
		return 0
	}
	low := strings.ToLower(body)
	hits := 0
	for _, t := range queryTerms {
		if strings.Contains(low, t) {
			hits++
		}
	}
	return float64(hits) / float64(len(queryTerms))
}

// RAGQuery queries vecdb for over-fetched candidates (3*k), deduplicates by snippet,
// reranks combining vector similarity + lexical overlap boost, and formats S3 citations.
func (s *Service) RAGQuery(ctx context.Context, rule IndexRule, query string, k int) (RAGResponse, error) {
	if k <= 0 {
		k = 5
	}
	fetchK := k * 3
	if fetchK < 10 {
		fetchK = 10
	}
	raw, err := s.Search(ctx, rule, query, fetchK)
	if err != nil {
		return RAGResponse{}, err
	}

	var parsed struct {
		Results []struct {
			ID      string            `json:"id"`
			Score   float64           `json:"score"`
			Payload map[string]string `json:"payload"`
		} `json:"results"`
		Hits []struct {
			ID      string            `json:"id"`
			Score   float64           `json:"score"`
			Payload map[string]string `json:"payload"`
		} `json:"hits"`
	}
	_ = json.Unmarshal(raw, &parsed)
	items := parsed.Results
	if len(items) == 0 {
		items = parsed.Hits
	}

	terms := queryTerms(query)
	seenBody := make(map[string]bool)
	cands := make([]RAGCitation, 0, len(items))
	for _, it := range items {
		body := it.Payload["body"]
		norm := strings.TrimSpace(strings.ToLower(body))
		if norm != "" && seenBody[norm] {
			continue
		}
		seenBody[norm] = true
		cidx, _ := strconv.Atoi(it.Payload["chunk_index"])
		lex := lexicalOverlapBoost(terms, body)
		finalScore := 0.7*it.Score + 0.3*lex
		cands = append(cands, RAGCitation{
			RecordID:    it.ID,
			Bucket:      it.Payload["bucket"],
			Key:         it.Payload["key"],
			ChunkIndex:  cidx,
			VectorScore: it.Score,
			FinalScore:  finalScore,
			Snippet:     body,
		})
	}
	sort.Slice(cands, func(i, j int) bool {
		return cands[i].FinalScore > cands[j].FinalScore
	})
	if len(cands) > k {
		cands = cands[:k]
	}

	var ctxBuf strings.Builder
	for i := range cands {
		cands[i].Rank = i + 1
		if i > 0 {
			ctxBuf.WriteString("\n\n")
		}
		fmt.Fprintf(&ctxBuf, "[%d] s3://%s/%s#chunk-%d\n%s",
			cands[i].Rank, cands[i].Bucket, cands[i].Key, cands[i].ChunkIndex, cands[i].Snippet)
	}
	return RAGResponse{
		Query:       query,
		Citations:   cands,
		ContextText: ctxBuf.String(),
	}, nil
}
