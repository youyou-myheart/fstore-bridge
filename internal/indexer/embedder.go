package indexer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	fnvOffset64 uint64 = 14695981039346656037
	fnvPrime64  uint64 = 1099511628211
)

// Embedder converts text chunks into dense float32 vectors for vecdb.
type Embedder interface {
	Dim() int
	Embed(ctx context.Context, texts []string) ([][]float32, error)
}

// LocalHashEmbedder is a zero-dependency deterministic feature-hashing embedder
// (unigram + bigram signed projection + L2 normalization) using inline zero-alloc
// FNV-1a hashing and pooled accumulators.
type LocalHashEmbedder struct {
	dim  int
	pool sync.Pool
}

func NewLocalHashEmbedder(dim int) *LocalHashEmbedder {
	if dim <= 0 {
		dim = 64
	}
	e := &LocalHashEmbedder{dim: dim}
	e.pool.New = func() any {
		buf := make([]float64, dim)
		return &buf
	}
	return e
}

func (e *LocalHashEmbedder) Dim() int { return e.dim }

func fnvAddByte(h uint64, b byte) uint64 {
	h ^= uint64(b)
	return h * fnvPrime64
}

func fnvAddLowerASCII(h uint64, s string) uint64 {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		h ^= uint64(c)
		h *= fnvPrime64
	}
	return h
}

func (e *LocalHashEmbedder) Embed(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	dim := uint64(e.dim)

	bufPtr := e.pool.Get().(*[]float64)
	vec := *bufPtr
	defer e.pool.Put(bufPtr)

	for i, text := range texts {
		clear(vec)
		var prevHash uint64
		hasPrev := false

		emit := func(tokHash uint64) {
			// Unigram feature
			uh := fnvAddByte(tokHash, 'u')
			idx := uh % dim
			if (uh>>63)&1 == 1 {
				vec[idx] -= 1.0
			} else {
				vec[idx] += 1.0
			}
			// Bigram feature combining previous token hash
			if hasPrev {
				bh := (prevHash ^ (tokHash * fnvPrime64)) * fnvPrime64
				bidx := bh % dim
				if (bh>>63)&1 == 1 {
					vec[bidx] -= 0.5
				} else {
					vec[bidx] += 0.5
				}
			}
			prevHash = tokHash
			hasPrev = true
		}

		// Zero-allocation single-pass tokenizer + inline FNV-1a hasher.
		tokStart := -1
		for pos := 0; pos < len(text); {
			c := text[pos]
			if c < utf8.RuneSelf {
				isAlnum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
				if isAlnum {
					if tokStart < 0 {
						tokStart = pos
					}
				} else if tokStart >= 0 {
					emit(fnvAddLowerASCII(fnvOffset64, text[tokStart:pos]))
					tokStart = -1
				}
				pos++
				continue
			}
			r, size := utf8.DecodeRuneInString(text[pos:])
			if unicode.IsLetter(r) || unicode.IsDigit(r) {
				if r >= 0x4e00 && r <= 0x9fff {
					if tokStart >= 0 {
						emit(fnvAddLowerASCII(fnvOffset64, text[tokStart:pos]))
						tokStart = -1
					}
					emit(fnvAddLowerASCII(fnvOffset64, text[pos:pos+size]))
				} else if tokStart < 0 {
					tokStart = pos
				}
			} else if tokStart >= 0 {
				emit(fnvAddLowerASCII(fnvOffset64, text[tokStart:pos]))
				tokStart = -1
			}
			pos += size
		}
		if tokStart >= 0 {
			emit(fnvAddLowerASCII(fnvOffset64, text[tokStart:]))
		}

		var norm float64
		for _, v := range vec {
			norm += v * v
		}
		f32 := make([]float32, e.dim)
		if norm > 0 {
			inv := 1.0 / math.Sqrt(norm)
			for k, v := range vec {
				f32[k] = float32(v * inv)
			}
		} else {
			f32[0] = 1.0
		}
		out[i] = f32
	}
	return out, nil
}

// OpenAIEmbedder calls any OpenAI-compatible POST /v1/embeddings endpoint with
// automatic sub-batching and exponential backoff retries on HTTP 429/5xx.
type OpenAIEmbedder struct {
	Endpoint     string
	APIKey       string
	Model        string
	dim          int
	MaxBatchSize int
	MaxRetries   int
	Client       *http.Client
}

func NewOpenAIEmbedder(endpoint, apiKey, model string, dim int) *OpenAIEmbedder {
	if model == "" {
		model = "text-embedding-3-small"
	}
	if dim <= 0 {
		dim = 1536
	}
	return &OpenAIEmbedder{
		Endpoint:     strings.TrimRight(endpoint, "/"),
		APIKey:       apiKey,
		Model:        model,
		dim:          dim,
		MaxBatchSize: 64,
		MaxRetries:   3,
		Client:       &http.Client{Timeout: 30 * time.Second},
	}
}

func (e *OpenAIEmbedder) Dim() int { return e.dim }

func (e *OpenAIEmbedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	if len(texts) == 0 {
		return nil, nil
	}
	bs := e.MaxBatchSize
	if bs <= 0 {
		bs = 64
	}
	out := make([][]float32, len(texts))
	for start := 0; start < len(texts); start += bs {
		end := start + bs
		if end > len(texts) {
			end = len(texts)
		}
		part, err := e.embedBatch(ctx, texts[start:end])
		if err != nil {
			return nil, err
		}
		copy(out[start:end], part)
	}
	return out, nil
}

func (e *OpenAIEmbedder) embedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	body, err := json.Marshal(map[string]any{
		"model": e.Model,
		"input": texts,
	})
	if err != nil {
		return nil, err
	}
	retries := e.MaxRetries
	if retries < 0 {
		retries = 0
	}
	var lastErr error
	for attempt := 0; attempt <= retries; attempt++ {
		if attempt > 0 {
			backoff := time.Duration(50*(1<<(attempt-1))) * time.Millisecond
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(backoff):
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.Endpoint+"/v1/embeddings", bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		if e.APIKey != "" {
			req.Header.Set("Authorization", "Bearer "+e.APIKey)
		}
		resp, err := e.Client.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			_ = resp.Body.Close()
			lastErr = fmt.Errorf("embedding api HTTP %d", resp.StatusCode)
			continue
		}
		if resp.StatusCode >= 300 {
			_ = resp.Body.Close()
			return nil, fmt.Errorf("embedding api HTTP %d", resp.StatusCode)
		}
		var parsed struct {
			Data []struct {
				Index     int       `json:"index"`
				Embedding []float32 `json:"embedding"`
			} `json:"data"`
		}
		decErr := json.NewDecoder(resp.Body).Decode(&parsed)
		_ = resp.Body.Close()
		if decErr != nil {
			return nil, decErr
		}
		out := make([][]float32, len(texts))
		for _, d := range parsed.Data {
			if d.Index >= 0 && d.Index < len(out) {
				out[d.Index] = d.Embedding
			}
		}
		return out, nil
	}
	return nil, lastErr
}

// ChunkText splits a document into overlapping UTF-8 rune chunks.
func ChunkText(text string, chunkSize, overlap int) []string {
	text = strings.TrimSpace(text)
	if text == "" {
		return nil
	}
	if chunkSize <= 0 {
		chunkSize = 512
	}
	if overlap < 0 || overlap >= chunkSize {
		overlap = chunkSize / 8
	}
	runes := []rune(text)
	if len(runes) <= chunkSize {
		return []string{text}
	}
	step := chunkSize - overlap
	var chunks []string
	for start := 0; start < len(runes); start += step {
		end := start + chunkSize
		if end > len(runes) {
			end = len(runes)
		}
		seg := strings.TrimSpace(string(runes[start:end]))
		if seg != "" {
			chunks = append(chunks, seg)
		}
		if end == len(runes) {
			break
		}
	}
	return chunks
}
