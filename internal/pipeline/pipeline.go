// Package pipeline wires the stages together and counts every one of them.
//
// Each stage is a bounded worker pool. Every stage bumps a ledger counter, so a
// zero-yield cycle prints the funnel and names the stage that produced nothing.
package pipeline

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"harvester/internal/config"
	"harvester/internal/ledger"
	"harvester/internal/scrape"
	"harvester/internal/search"
	"harvester/internal/tokens"
	"harvester/internal/vault"
	"harvester/internal/verify"
)

type Options struct {
	DryRun bool // search through regex only: no verify, no vault writes
	Quiet  bool
	// MaxQueries caps the query matrix. Zero means run all of it. A small cap
	// turns dry-run into a fast sample of the whole pipeline.
	MaxQueries int
	// OnLive fires once per newly verified key, with the file it came from.
	// It runs on a verify worker, so it must not block for long.
	OnLive func(key, info, source string)
}

type Pipeline struct {
	cfg      *config.Config
	pool     *tokens.Pool
	vault    *vault.Vault
	verifier verify.Verifier
	search   *search.Engine
	scrape   *scrape.Engine
	led      *ledger.Ledger
	opts     Options
}

func New(cfg *config.Config, pool *tokens.Pool, v *vault.Vault, ver verify.Verifier, opts Options) *Pipeline {
	return &Pipeline{
		cfg:      cfg,
		pool:     pool,
		vault:    v,
		verifier: ver,
		search:   search.New(cfg, pool),
		scrape:   scrape.New(cfg, pool),
		led:      ledger.New(),
		opts:     opts,
	}
}

func (p *Pipeline) Ledger() *ledger.Ledger { return p.led }

func (p *Pipeline) log(format string, a ...any) {
	if !p.opts.Quiet {
		fmt.Printf(format+"\n", a...)
	}
}

// Cycle runs one full pass. Stages are sequential; each stage fans out across a
// bounded pool.
func (p *Pipeline) Cycle(ctx context.Context) error {
	p.led.Reset()

	queries := p.search.Queries()
	if p.opts.MaxQueries > 0 && len(queries) > p.opts.MaxQueries {
		// Deterministic stride sample: spreads the cap across the whole matrix
		// instead of taking a prefix of one anchor family.
		stride := len(queries) / p.opts.MaxQueries
		if stride < 1 {
			stride = 1
		}
		sampled := make([]string, 0, p.opts.MaxQueries)
		for i := 0; i < len(queries) && len(sampled) < p.opts.MaxQueries; i += stride {
			sampled = append(sampled, queries[i])
		}
		p.log("[search] sampling %d of %d queries", len(sampled), len(queries))
		queries = sampled
	}
	p.led.Queries.Add(uint64(len(queries)))
	p.log("[search] %d queries", len(queries))

	// ---- stage 1: search -------------------------------------------------
	var (
		mu      sync.Mutex
		rawHits []search.Hit
		wg      sync.WaitGroup
		done    atomic.Uint64
	)
	sem := make(chan struct{}, p.cfg.Concurrency.Search)
	for _, q := range queries {
		wg.Add(1)
		go func(q string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			if ctx.Err() != nil {
				return
			}
			hits, err := p.search.Run(q)
			if err != nil && !p.opts.Quiet {
				fmt.Printf("[search] %s: %v\n", q, err)
			}
			mu.Lock()
			rawHits = append(rawHits, hits...)
			mu.Unlock()

			n := done.Add(1)
			if !p.opts.Quiet && n%50 == 0 {
				p.log("[search] %d/%d queries done, %d raw hits so far", n, len(queries), len(rawHits))
			}
		}(q)
	}
	wg.Wait()
	p.led.Hits.Add(uint64(len(rawHits)))

	// ---- stage 2: path filter + url dedup --------------------------------
	filtered := p.search.Filter(rawHits)
	p.led.AfterFilter.Add(uint64(len(filtered)))

	seenURL := map[string]bool{}
	var fresh []search.Hit
	for _, h := range filtered {
		k := h.Key()
		if seenURL[k] || p.vault.KnownURL(k) {
			continue
		}
		seenURL[k] = true
		fresh = append(fresh, h)
	}
	p.log("[filter] %d hits -> %d after path filter -> %d not already scraped",
		len(rawHits), len(filtered), len(fresh))

	// ---- stage 3: scrape + extract ---------------------------------------
	type candidate struct {
		key    string
		source string
	}
	var (
		candMu    sync.Mutex
		candidates []candidate
		seenKey   = map[string]bool{}
	)
	ssem := make(chan struct{}, p.cfg.Concurrency.Scrape)
	for _, h := range fresh {
		wg.Add(1)
		go func(h search.Hit) {
			defer wg.Done()
			ssem <- struct{}{}
			defer func() { <-ssem }()
			if ctx.Err() != nil {
				return
			}

			body, err := p.scrape.Fetch(h)
			if !p.opts.DryRun {
				// Mark scraped even on failure: the file was reached, and the
				// url cache is permanent by design.
				p.vault.AddURL(h.Key())
			}
			if err != nil {
				p.led.FetchFailed.Add(1)
				return
			}
			p.led.Fetched.Add(1)

			keys := p.scrape.Extract(body)
			if len(keys) == 0 {
				return
			}
			candMu.Lock()
			for _, k := range keys {
				if seenKey[k] {
					continue
				}
				seenKey[k] = true
				candidates = append(candidates, candidate{key: k, source: h.Key()})
			}
			candMu.Unlock()
		}(h)
	}
	wg.Wait()
	p.led.RegexMatches.Add(uint64(len(candidates)))
	p.log("[scrape] %d fetched (%d failed) -> %d candidate keys",
		p.led.Fetched.Load(), p.led.FetchFailed.Load(), len(candidates))

	if p.opts.DryRun {
		p.log("[dry-run] stopping before verify; no vault writes")
		return nil
	}

	// ---- stage 4: verify --------------------------------------------------
	var vwg sync.WaitGroup
	vsem := make(chan struct{}, p.cfg.Concurrency.Verify)
	for _, c := range candidates {
		if p.vault.Known(c.key) {
			continue
		}
		vwg.Add(1)
		go func(c candidate) {
			defer vwg.Done()
			vsem <- struct{}{}
			defer func() { <-vsem }()
			if ctx.Err() != nil {
				return
			}

			res := p.verifier.Verify(ctx, c.key)
			switch {
			case res.Live:
				p.led.VerifiedLive.Add(1)
				line := c.key
				if res.Info != "" {
					line += " | " + res.Info
				}
				if p.vault.AddLive(c.key, line) {
					p.log("  LIVE %s  <- %s", mask(c.key), c.source)
					if p.opts.OnLive != nil {
						p.opts.OnLive(c.key, res.Info, c.source)
					}
				}
			case res.Permanent:
				p.led.VerifiedDead.Add(1)
				p.vault.AddDead(c.key)
			default:
				// Quota exhaustion and inconclusive checks stay re-checkable.
				if res.Reason == "no_credits" {
					p.led.NoCredits.Add(1)
					p.vault.AddNoCredits(c.key)
				} else {
					p.led.Inconclusive.Add(1)
				}
			}
		}(c)
	}
	vwg.Wait()

	p.log("[verify] %d live | %d permanent dead | %d no credits | %d inconclusive",
		p.led.VerifiedLive.Load(), p.led.VerifiedDead.Load(),
		p.led.NoCredits.Load(), p.led.Inconclusive.Load())
	return nil
}

func mask(k string) string {
	if len(k) <= 12 {
		return k
	}
	return k[:10] + "..." + k[len(k)-4:]
}
