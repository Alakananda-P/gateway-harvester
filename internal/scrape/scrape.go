// Package scrape downloads file bodies and extracts candidate keys through
// four de-obfuscation layers.
package scrape

import (
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"harvester/internal/config"
	"harvester/internal/search"
	"harvester/internal/tokens"
)

var binaryMagic = [][]byte{
	{0x89, 'P', 'N', 'G'}, {'%', 'P', 'D', 'F'}, {0xff, 0xd8, 0xff},
	{'M', 'Z'}, {'G', 'I', 'F', '8'}, {'R', 'I', 'F', 'F'},
	{0x7f, 'E', 'L', 'F'}, {'P', 'K', 0x03, 0x04},
}

var (
	b64Block = regexp.MustCompile(`[A-Za-z0-9+/=]{40,}`)
	hexBlock = regexp.MustCompile(`[a-fA-F0-9]{80,}`)
)

type Engine struct {
	cfg    *config.Config
	pool   *tokens.Pool
	client *http.Client
}

func New(cfg *config.Config, pool *tokens.Pool) *Engine {
	return &Engine{
		cfg:    cfg,
		pool:   pool,
		client: &http.Client{Timeout: 20 * time.Second},
	}
}

// Fetch downloads a file's raw body. The path is escaped - the Go harvester
// built this URL unescaped, so any path containing a space failed outright.
func (e *Engine) Fetch(h search.Hit) (string, error) {
	esc := url.PathEscape(h.Path)
	token, ok := e.pool.AcquireCore()
	if !ok {
		return "", fmt.Errorf("token pool exhausted")
	}

	api := fmt.Sprintf("https://api.github.com/repos/%s/contents/%s", h.Repo, esc)
	if body, err := e.get(api, token, "application/vnd.github.v3.raw"); err == nil {
		return body, nil
	}

	// Contents API failed (rate limit, size, branch). Try raw on both default
	// branch names.
	for _, br := range []string{"main", "master"} {
		raw := fmt.Sprintf("https://raw.githubusercontent.com/%s/%s/%s", h.Repo, br, esc)
		if body, err := e.get(raw, token, ""); err == nil {
			return body, nil
		}
	}
	return "", fmt.Errorf("fetch failed for %s", h.Key())
}

func (e *Engine) get(u, token, accept string) (string, error) {
	req, err := http.NewRequest("GET", u, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "token "+token)
	req.Header.Set("User-Agent", "harvester/1.0")
	if accept != "" {
		req.Header.Set("Accept", accept)
	}

	resp, err := e.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode == 401 {
		e.pool.MarkDead(token)
		return "", fmt.Errorf("401")
	}
	if resp.StatusCode != 200 {
		return "", fmt.Errorf("HTTP %d", resp.StatusCode)
	}

	// Read one byte past the cap so an oversized file is detectable.
	body, err := io.ReadAll(io.LimitReader(resp.Body, e.cfg.Scrape.MaxFileSize+1))
	if err != nil {
		return "", err
	}
	if int64(len(body)) > e.cfg.Scrape.MaxFileSize {
		return "", fmt.Errorf("file exceeds max_file_size")
	}
	if isBinary(body) {
		return "", fmt.Errorf("binary file")
	}
	return string(body), nil
}

func isBinary(b []byte) bool {
	if len(b) < 4 {
		return false
	}
	for _, m := range binaryMagic {
		if len(b) >= len(m) && string(b[:len(m)]) == string(m) {
			return true
		}
	}
	return false
}

// Extract scans content through four layers and returns every candidate key.
//
// Layers: raw, cleaned (quotes/plus/spaces stripped - catches keys split by
// string concatenation), base64-decoded blocks, hex-decoded blocks.
//
// A pattern marked require_context only contributes when the file also mentions
// one of the provider's context keywords. This is what keeps prefix-less key
// formats from flooding the verify stage.
func (e *Engine) Extract(content string) []string {
	lower := strings.ToLower(content)
	hasCtx := false
	for _, kw := range e.cfg.ContextKeywords {
		if strings.Contains(lower, strings.ToLower(kw)) {
			hasCtx = true
			break
		}
	}

	layers := []string{
		content,
		strings.NewReplacer(`"`, "", `'`, "", "+", "", " ", "").Replace(content),
	}
	for _, b := range b64Block.FindAllString(content, -1) {
		if dec, err := base64.StdEncoding.DecodeString(b); err == nil {
			layers = append(layers, string(dec))
		}
	}
	for _, h := range hexBlock.FindAllString(content, -1) {
		if dec, err := hex.DecodeString(h); err == nil {
			layers = append(layers, string(dec))
		}
	}

	seen := map[string]bool{}
	var out []string
	for _, layer := range layers {
		for _, p := range e.cfg.Patterns {
			if p.RequireContext && !hasCtx {
				continue
			}
			for _, m := range p.Re().FindAllString(layer, -1) {
				m = strings.TrimSpace(m)
				if m == "" || seen[m] {
					continue
				}
				seen[m] = true
				out = append(out, m)
			}
		}
	}
	return out
}
