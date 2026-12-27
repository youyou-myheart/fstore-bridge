package indexer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"math"
	"net/http"
	"strings"
	"unicode"
)

// Embedder converts text chunks into dense float32 vectors for vecdb.
type Embedder interface {
	Dim() int
	Embed(ctx context.Context, texts []string) ([][]float32, error)
}

// LocalHashEmbedder is a zero-dependency deterministic feature-hashing embedder
// (unigram + bigram signed projection + L2 normalization) that preserves lexical
// cosine similarity and requires no external API keys for testing or air-gapped runs.
type LocalHashEmbedder struct {
	dim int
}

func NewLocalHashEmbedder(dim int) *LocalHashEmbedder {
	if dim <= 0 {
		dim = 64
	}
	return &LocalHashEmbedder{dim: dim}
}

func (e *LocalHashEmbedder) Dim() int { return e.dim }

func tokenize(s string) []string {
	var tokens []string
	var cur strings.Builder
	flush := func() {
		if cur.Len() > 0 {
			tokens = append(tokens, strings.ToLower(cur.String()))
			cur.Reset()
		}
	}
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			cur.WriteRune(r)
		} else {
			flush()
			if r >= 0x4e00 && r <= 0x9fff {
				tokens = append(tokens, string(r))
			}
		}
	}
	flush()
	return tokens
}

func (e *LocalHashEmbedder) Embed(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i, text := range texts {
		vec := make([]float64, e.dim)
		toks := tokenize(text)
		addFeature := func(feat string, weight float64) {
			h := fnv.New64a()
			_, _ = h.Write([]byte(feat))
			sum := h.Sum64()
			idx := int(sum % uint64(e.dim))
			sign := 1.0
			if (sum>>63)&1 == 1 {
				sign = -1.0
			}
			vec[idx] += sign * weight
		}
		for j, tok := range toks {
			addFeature("u:"+tok, 1.0)
			if j+1 < len(toks) {
				addFeature("b:"+tok+"_"+toks[j+1], 0.5)
			}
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

// OpenAIEmbedder calls any OpenAI-compatible POST /v1/embeddings endpoint.
type OpenAIEmbedder struct {
	Endpoint string
	APIKey   string
	Model    string
	dim      int
	Client   *http.Client
}

func NewOpenAIEmbedder(endpoint, apiKey, model string, dim int) *OpenAIEmbedder {
	if model == "" {
		model = "text-embedding-3-small"
	}
	if dim <= 0 {
		dim = 1536
	}
	return &OpenAIEmbedder{
		Endpoint: strings.TrimRight(endpoint, "/"),
		APIKey:   apiKey,
		Model:    model,
		dim:      dim,
		Client:   &http.Client{},
	}
}

func (e *OpenAIEmbedder) Dim() int { return e.dim }

func (e *OpenAIEmbedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	body, err := json.Marshal(map[string]any{
		"model": e.Model,
		"input": texts,
	})
	if err != nil {
		return nil, err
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
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("embedding api HTTP %d", resp.StatusCode)
	}
	var parsed struct {
		Data []struct {
			Index     int       `json:"index"`
			Embedding []float32 `json:"embedding"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return nil, err
	}
	out := make([][]float32, len(texts))
	for _, d := range parsed.Data {
		if d.Index >= 0 && d.Index < len(out) {
			out[d.Index] = d.Embedding
		}
	}
	return out, nil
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
