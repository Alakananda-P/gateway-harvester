// Package tokens reads the GitHub token vault and hands out tokens under a
// per-token minimum interval.
//
// GitHub allows 10 code-search requests per minute per token. Rather than a
// global concurrency cap, each token carries a nextAvailable timestamp and the
// pool hands out whichever token is free first - so adding tokens adds
// throughput linearly.
package tokens

import (
	"fmt"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"
)

var tokenRe = regexp.MustCompile(`^(ghp_[A-Za-z0-9]{36}|github_pat_[A-Za-z0-9_]{82}|gho_[A-Za-z0-9]{36}|ghu_[A-Za-z0-9]{36})$`)

type Token struct {
	Value         string
	NextAvailable time.Time
	Dead          bool
}

type Pool struct {
	mu        sync.Mutex
	tokens    []*Token
	waitLimit time.Duration
}

// GitHub allows 10 code-search requests per minute per token, and 5000 core
// requests per hour. Using one interval for both would throttle fetching to a
// tenth of what it could do.
const (
	SearchInterval = 6 * time.Second   // 10/min
	CoreInterval   = 720 * time.Millisecond // 5000/hr
)

func NewPool(values []string) *Pool {
	p := &Pool{waitLimit: 30 * time.Second}
	seen := map[string]bool{}
	for _, v := range values {
		v = strings.TrimSpace(v)
		if v == "" || seen[v] {
			continue
		}
		seen[v] = true
		p.tokens = append(p.tokens, &Token{Value: v})
	}
	return p
}

// Load reads a git.env-style file. Both GITHUB_TOKEN_N="..." and GIT_TOKEN_N=...
// layouts are accepted; anything that is not a GitHub token is ignored.
func Load(path string) ([]string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	var out []string
	seen := map[string]bool{}
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") || !strings.Contains(line, "=") {
			continue
		}
		val := strings.TrimSpace(strings.SplitN(line, "=", 2)[1])
		val = strings.Trim(val, `"'`)
		// Tolerate trailing comments: KEY=value  # note
		if i := strings.Index(val, "  #"); i >= 0 {
			val = strings.TrimSpace(val[:i])
		}
		if !tokenRe.MatchString(val) || seen[val] {
			continue
		}
		seen[val] = true
		out = append(out, val)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s: no GitHub tokens found", path)
	}
	return out, nil
}

// FromList parses a pool from a single string, split on commas, whitespace or
// semicolons. It applies the same validation as Load, so a malformed entry is
// dropped rather than poisoning the rotation. This is how the Render
// deployment supplies its pool through GITHUB_TOKENS.
func FromList(raw string) ([]string, error) {
	var out []string
	seen := map[string]bool{}
	for _, f := range strings.FieldsFunc(raw, func(r rune) bool {
		return r == ',' || r == ';' || r == ' ' || r == '\t' || r == '\n' || r == '\r'
	}) {
		f = strings.Trim(strings.TrimSpace(f), `"'`)
		if !tokenRe.MatchString(f) || seen[f] {
			continue
		}
		seen[f] = true
		out = append(out, f)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no valid GitHub tokens in list")
	}
	return out, nil
}

// AcquireSearch blocks until a token is free for a code-search request.
func (p *Pool) AcquireSearch() (string, bool) { return p.acquire(SearchInterval) }

// AcquireCore blocks until a token is free for a contents/core request.
func (p *Pool) AcquireCore() (string, bool) { return p.acquire(CoreInterval) }

// acquire blocks until a token is free, then returns it. ok is false when every
// token is dead.
func (p *Pool) acquire(interval time.Duration) (string, bool) {
	for {
		p.mu.Lock()
		var best *Token
		now := time.Now()
		for _, t := range p.tokens {
			if t.Dead {
				continue
			}
			if best == nil || t.NextAvailable.Before(best.NextAvailable) {
				best = t
			}
		}
		if best == nil {
			p.mu.Unlock()
			return "", false
		}
		wait := best.NextAvailable.Sub(now)
		if wait <= 0 {
			best.NextAvailable = now.Add(interval)
			v := best.Value
			p.mu.Unlock()
			return v, true
		}
		p.mu.Unlock()

		if wait > p.waitLimit {
			wait = p.waitLimit
		}
		time.Sleep(wait)
	}
}

// MarkDead evicts a token for the lifetime of the process.
func (p *Pool) MarkDead(v string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, t := range p.tokens {
		if t.Value == v {
			t.Dead = true
			return
		}
	}
}

// Add inserts a token at runtime, so the Telegram bot can grow the pool without
// a restart. Returns false when the token was already present.
func (p *Pool) Add(v string) bool {
	v = strings.TrimSpace(v)
	if v == "" {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, t := range p.tokens {
		if t.Value == v {
			return false
		}
	}
	p.tokens = append(p.tokens, &Token{Value: v})
	return true
}

func (p *Pool) Stats() (alive, dead int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, t := range p.tokens {
		if t.Dead {
			dead++
		} else {
			alive++
		}
	}
	return
}
