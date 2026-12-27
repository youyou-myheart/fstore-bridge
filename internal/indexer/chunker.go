package indexer

import (
	"bytes"
	"compress/zlib"
	"html"
	"io"
	"path/filepath"
	"regexp"
	"strings"
)

var (
	reScriptStyle = regexp.MustCompile(`(?is)<(script|style)[^>]*>.*?</(script|style)>`)
	reHTMLTag     = regexp.MustCompile(`<[^>]+>`)
	reMultiSpace  = regexp.MustCompile(`[ \t]+`)
	reCodeBound   = regexp.MustCompile(`^(func\s|def\s|class\s|type\s|fn\s|pub\s+fn\s|struct\s|impl\s|interface\s|export\s+(default\s+)?(function|class)\s)`)
)

// ChunkDocument performs format-aware semantic chunking for Markdown, source code,
// HTML, and PDF documents, falling back to UTF-8 rune overlap chunking for plain text.
func ChunkDocument(key, contentType string, raw []byte, chunkSize, overlap int) []string {
	if len(raw) == 0 {
		return nil
	}
	if chunkSize <= 0 {
		chunkSize = 512
	}
	if overlap < 0 || overlap >= chunkSize {
		overlap = chunkSize / 8
	}
	ext := strings.ToLower(filepath.Ext(key))
	ct := strings.ToLower(contentType)

	switch {
	case ext == ".pdf" || strings.Contains(ct, "application/pdf") || bytes.HasPrefix(raw, []byte("%PDF-")):
		extracted := extractPDFText(raw)
		if extracted == "" {
			return nil
		}
		return ChunkText(extracted, chunkSize, overlap)
	case ext == ".md" || ext == ".markdown" || strings.Contains(ct, "text/markdown"):
		return chunkMarkdown(string(raw), chunkSize, overlap)
	case ext == ".html" || ext == ".htm" || strings.Contains(ct, "text/html"):
		return ChunkText(stripHTML(string(raw)), chunkSize, overlap)
	case isCodeExt(ext):
		return chunkCode(string(raw), chunkSize, overlap)
	default:
		return ChunkText(string(raw), chunkSize, overlap)
	}
}

func isCodeExt(ext string) bool {
	switch ext {
	case ".go", ".py", ".js", ".ts", ".tsx", ".jsx", ".rs", ".cpp", ".cc", ".c", ".h", ".hpp", ".java", ".kt":
		return true
	}
	return false
}

func chunkMarkdown(text string, chunkSize, overlap int) []string {
	lines := strings.Split(text, "\n")
	var sections []string
	var cur strings.Builder
	var activeHeading string

	flush := func() {
		s := strings.TrimSpace(cur.String())
		if s == "" {
			cur.Reset()
			return
		}
		if len([]rune(s)) <= chunkSize {
			sections = append(sections, s)
		} else {
			for _, sub := range ChunkText(s, chunkSize, overlap) {
				if activeHeading != "" && !strings.HasPrefix(sub, activeHeading) {
					sections = append(sections, activeHeading+"\n"+sub)
				} else {
					sections = append(sections, sub)
				}
			}
		}
		cur.Reset()
	}

	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "#") && strings.Contains(trimmed, " ") {
			flush()
			activeHeading = trimmed
		}
		if cur.Len() > 0 {
			cur.WriteByte('\n')
		}
		cur.WriteString(line)
	}
	flush()
	return sections
}

func chunkCode(text string, chunkSize, overlap int) []string {
	lines := strings.Split(text, "\n")
	var chunks []string
	var cur strings.Builder

	flush := func() {
		s := strings.TrimSpace(cur.String())
		if s == "" {
			cur.Reset()
			return
		}
		if len([]rune(s)) <= chunkSize {
			chunks = append(chunks, s)
		} else {
			chunks = append(chunks, ChunkText(s, chunkSize, overlap)...)
		}
		cur.Reset()
	}

	for _, line := range lines {
		if reCodeBound.MatchString(line) && cur.Len() > 0 {
			flush()
		}
		if cur.Len() > 0 {
			cur.WriteByte('\n')
		}
		cur.WriteString(line)
	}
	flush()
	return chunks
}

func stripHTML(s string) string {
	s = reScriptStyle.ReplaceAllString(s, " ")
	s = reHTMLTag.ReplaceAllString(s, " ")
	s = html.UnescapeString(s)
	s = reMultiSpace.ReplaceAllString(s, " ")
	return strings.TrimSpace(s)
}

// extractPDFText extracts literal text operators from uncompressed and FlateDecode PDF streams
// without external C dependencies.
func extractPDFText(raw []byte) string {
	var out strings.Builder
	extractLiterals := func(buf []byte) {
		inStr := false
		esc := false
		var cur bytes.Buffer
		for i := 0; i < len(buf); i++ {
			b := buf[i]
			if !inStr {
				if b == '(' {
					inStr = true
					cur.Reset()
				}
				continue
			}
			if esc {
				switch b {
				case 'n':
					cur.WriteByte('\n')
				case 'r':
					cur.WriteByte('\r')
				case 't':
					cur.WriteByte('\t')
				default:
					cur.WriteByte(b)
				}
				esc = false
				continue
			}
			if b == '\\' {
				esc = true
				continue
			}
			if b == ')' {
				inStr = false
				s := strings.TrimSpace(cur.String())
				if s != "" {
					if out.Len() > 0 {
						out.WriteByte(' ')
					}
					out.WriteString(s)
				}
				continue
			}
			if b >= 32 && b < 127 {
				cur.WriteByte(b)
			}
		}
	}

	// 1. Scan stream ... endstream blocks (trying zlib inflate first for FlateDecode).
	pos := 0
	foundStream := false
	for {
		idx := bytes.Index(raw[pos:], []byte("stream"))
		if idx < 0 {
			break
		}
		start := pos + idx + len("stream")
		if start < len(raw) && raw[start] == '\r' {
			start++
		}
		if start < len(raw) && raw[start] == '\n' {
			start++
		}
		endIdx := bytes.Index(raw[start:], []byte("endstream"))
		if endIdx < 0 {
			break
		}
		foundStream = true
		body := bytes.TrimRight(raw[start:start+endIdx], "\r\n")
		if zr, err := zlib.NewReader(bytes.NewReader(body)); err == nil {
			if dec, err := io.ReadAll(io.LimitReader(zr, 8<<20)); err == nil {
				extractLiterals(dec)
			}
			_ = zr.Close()
		} else {
			extractLiterals(body)
		}
		pos = start + endIdx + len("endstream")
	}
	if !foundStream || out.Len() == 0 {
		extractLiterals(raw)
	}
	return strings.TrimSpace(out.String())
}
