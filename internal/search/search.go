// Package search generates the query matrix and runs GitHub code search.
//
// Two things here exist because of the Go harvester's 271-hour zero yield:
//
//   - Size shards break GitHub's 1,000-result wall, so a query can reach past
//     the first thousand hits.
//   - The path filter runs in code. GitHub's `filename:.env` is a substring
//     match and `NOT example` filters content only, never the path - so
//     .env.local.example, .env_sample and .envrc all come back as hits.
package search

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"harvester/internal/config"
	"harvester/internal/tokens"
)

type Hit struct {
	Repo string
	Path string
}

func (h Hit) Key() string { return h.Repo + "/" + h.Path }

type Engine struct {
	cfg    *config.Config
	pool   *tokens.Pool
	client *http.Client
}

func New(cfg *config.Config, pool *tokens.Pool) *Engine {
	return &Engine{
		cfg:    cfg,
		pool:   pool,
		client: &http.Client{Timeout: 25 * time.Second},
	}
}

// Queries builds the matrix. Anchors are combined with extensions, filenames,
// paths and size shards; each combination is one query.
func (e *Engine) Queries() []string {
	s := e.cfg.Search
	set := map[string]bool{}
	add := func(q string) {
		q = strings.TrimSpace(q)
		// GitHub rejects unbalanced quotes and over-long queries.
		if q == "" || len(q) > 190 || strings.Count(q, `"`)%2 != 0 {
			return
		}
		set[q] = true
	}

	for _, a := range s.Anchors {
		add(a)
		for _, sh := range s.SizeShards {
			add(a + " " + sh)
		}
		for _, ext := range s.Extensions {
			add(a + " extension:" + ext)
		}
		for _, fn := range s.Filenames {
			add(a + " filename:" + fn)
		}
		for _, p := range s.Paths {
			add(a + " path:" + p)
		}
	}
	for _, q := range s.Extra {
		add(q)
	}

	out := make([]string, 0, len(set))
	for q := range set {
		out = append(out, q)
	}
	return out
}

// Run executes one query across its pages and returns the raw hits. Path
// filtering happens in the caller so the funnel can count both.
func (e *Engine) Run(query string) ([]Hit, error) {
	var out []Hit
	for page := 1; page <= e.cfg.Search.MaxPages; page++ {
		token, ok := e.pool.AcquireSearch()
		if !ok {
			return out, fmt.Errorf("token pool exhausted")
		}

		u := fmt.Sprintf("https://api.github.com/search/code?q=%s&per_page=100&page=%d",
			url.QueryEscape(query), page)
		req, err := http.NewRequest("GET", u, nil)
		if err != nil {
			return out, err
		}
		req.Header.Set("Authorization", "token "+token)
		req.Header.Set("Accept", "application/vnd.github.v3+json")
		req.Header.Set("User-Agent", "harvester/1.0")

		resp, err := e.client.Do(req)
		if err != nil {
			return out, err
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		switch resp.StatusCode {
		case 200:
			var res struct {
				Items []struct {
					Path       string `json:"path"`
					Repository struct {
						FullName string `json:"full_name"`
					} `json:"repository"`
				} `json:"items"`
			}
			if err := json.Unmarshal(body, &res); err != nil {
				return out, err
			}
			if len(res.Items) == 0 {
				return out, nil
			}
			for _, it := range res.Items {
				if it.Repository.FullName == "" || it.Path == "" {
					continue
				}
				out = append(out, Hit{Repo: it.Repository.FullName, Path: it.Path})
			}
			if len(res.Items) < 100 {
				return out, nil
			}
		case 401:
			e.pool.MarkDead(token)
			return out, fmt.Errorf("token rejected (401)")
		case 403, 429:
			// Secondary rate limit: back off and stop this query.
			time.Sleep(10 * time.Second)
			return out, nil
		case 422:
			// Invalid query syntax - nothing to gain by retrying.
			return out, nil
		default:
			return out, fmt.Errorf("search %s: HTTP %d", query, resp.StatusCode)
		}
	}
	return out, nil
}

// Filter drops hits whose path looks like a template. This is the stage that
// the Go harvester did not have.
func (e *Engine) Filter(hits []Hit) []Hit {
	ex := e.cfg.ExcludePath()
	out := make([]Hit, 0, len(hits))
	for _, h := range hits {
		if ex.MatchString(h.Path) {
			continue
		}
		out = append(out, h)
	}
	return out
}
