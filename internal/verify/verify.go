// Package verify defines what "live" means for a provider.
//
// A provider supplies a small Verifier. Model-based providers can use PickModel
// to resolve a working model from the live catalog instead of hardcoding an ID
// that quietly rots.
package verify

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

type Result struct {
	Live bool
	// Permanent marks a credential that can never come back (401, revoked).
	// False with Live false means quota exhaustion or an inconclusive check,
	// which stays re-checkable on the next run.
	Permanent bool
	Info      string
	Reason    string
}

type Verifier interface {
	Name() string
	Verify(ctx context.Context, key string) Result
}

// NewVerifier builds a provider's verifier. Registered by the provider package.
type NewVerifier func() (Verifier, error)

var (
	regMu    sync.Mutex
	registry = map[string]NewVerifier{}
)

func Register(name string, f NewVerifier) {
	regMu.Lock()
	defer regMu.Unlock()
	registry[name] = f
}

func Lookup(name string) (NewVerifier, bool) {
	regMu.Lock()
	defer regMu.Unlock()
	f, ok := registry[name]
	return f, ok
}

func Registered() []string {
	regMu.Lock()
	defer regMu.Unlock()
	out := make([]string, 0, len(registry))
	for n := range registry {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

var httpClient = &http.Client{Timeout: 25 * time.Second}

func Client() *http.Client { return httpClient }

// ---------------------------------------------------------------------------
// Catalog-driven model selection
// ---------------------------------------------------------------------------

// PickModel returns a usable model ID for a key.
//
// It fetches the provider's live model catalog, then prefers the first entry of
// preferred that the catalog actually contains. If none of them exist, it falls
// back once to the first catalog entry matching fallbackRe - no further retries.
//
// Hardcoded IDs rot: models-api-auditor.py gates on gpt-6.1-terra and
// gpt-6.2-astra, neither of which appears in the live 94-model catalog.
func PickModel(ctx context.Context, key, catalogURL, authHeader string, preferred []string, fallbackRe string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", catalogURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set(authHeader, key)
	req.Header.Set("User-Agent", "harvester/1.0")

	resp, err := httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return "", fmt.Errorf("catalog HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return "", err
	}

	var doc struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
		Models []struct {
			Name string `json:"name"`
		} `json:"models"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return "", fmt.Errorf("catalog parse: %w", err)
	}

	available := map[string]bool{}
	var names []string
	for _, m := range doc.Data {
		if m.ID != "" {
			available[m.ID] = true
			names = append(names, m.ID)
		}
	}
	for _, m := range doc.Models {
		// Google returns "models/gemini-x"; strip the prefix.
		n := strings.TrimPrefix(m.Name, "models/")
		if n != "" {
			available[n] = true
			names = append(names, n)
		}
	}
	if len(names) == 0 {
		return "", fmt.Errorf("catalog empty")
	}

	for _, p := range preferred {
		if available[p] {
			return p, nil
		}
	}

	if fallbackRe != "" {
		for _, n := range names {
			if strings.Contains(strings.ToLower(n), strings.ToLower(fallbackRe)) {
				return n, nil
			}
		}
	}
	return "", fmt.Errorf("no preferred model in catalog and no fallback matched (preferred %v)", preferred)
}
