// Package gateway verifies keys for OpenAI-compatible proxy gateways.
//
// Every gateway here fronts a pooled upstream, so a key can be a perfectly valid
// credential and still be unable to serve a request. That distinction drives the
// whole package: only 401 means the key is gone for good, and every other
// refusal is temporary and must stay re-checkable.
package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"harvester/internal/verify"
)

// Spec describes one gateway. A provider supplies this and nothing else.
type Spec struct {
	Name string
	// Base is the OpenAI-compatible root, e.g. https://api.freeaiapikey.com/v1
	Base string
	// Preferred model IDs, tried in order.
	Preferred []string
	// Catalog is the /models URL. Catalogs on these gateways are public, so it
	// is fetched without auth: a revoked key still resolves a model and then
	// fails the chat call, which is what classifies it.
	Catalog string
	// FallbackRe picks a model from the catalog when none of Preferred exist.
	FallbackRe string
}

// Verify classifies one key.
//
//	200                -> Live
//	401                -> Permanent (revoked)
//	402/403/429/503    -> no_credits: credential works, gateway cannot serve
//	400/404/410        -> wrong model, try the next one
//
// The middle group is the reason this is not a plain liveness check. A Vercel
// key that wants a credit card, an OpenCode key that wants a balance and a
// FreeAIapikey key whose upstream pool is empty are all real credentials; the
// moment the gateway can serve again they become usable, so they must not be
// written to the permanent dead file.
func (s Spec) Verify(ctx context.Context, key string) verify.Result {
	models := s.models(ctx)
	if len(models) == 0 {
		return verify.Result{Reason: "no_model"}
	}

	last := ""
	for _, m := range models {
		status, err := s.chat(ctx, key, m)
		if err != nil {
			return verify.Result{Reason: "network_error"}
		}
		switch status {
		case 200:
			return verify.Result{Live: true, Info: "model: " + m}
		case 401:
			return verify.Result{Permanent: true, Reason: "revoked"}
		case 402, 403, 429, 503:
			return verify.Result{Reason: "no_credits"}
		case 400, 404, 410:
			last = fmt.Sprintf("%s:http_%d", m, status)
		default:
			return verify.Result{Reason: fmt.Sprintf("http_%d", status)}
		}
	}
	return verify.Result{Reason: "no_model_worked:" + last}
}

// models returns the catalog-resolved model first, then the static preferences,
// deduplicated. The catalog entry goes first because a hardcoded ID rots.
func (s Spec) models(ctx context.Context) []string {
	out := make([]string, 0, len(s.Preferred)+1)
	seen := map[string]bool{}
	add := func(m string) {
		if m == "" || seen[m] {
			return
		}
		seen[m] = true
		out = append(out, m)
	}
	if m, err := s.resolve(ctx); err == nil {
		add(m)
	}
	for _, m := range s.Preferred {
		add(m)
	}
	return out
}

// resolve picks a model that actually exists in the live catalog.
func (s Spec) resolve(ctx context.Context) (string, error) {
	if s.Catalog == "" {
		return "", errors.New("no catalog configured")
	}
	req, err := http.NewRequestWithContext(ctx, "GET", s.Catalog, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", "harvester/1.0")

	resp, err := verify.Client().Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return "", fmt.Errorf("catalog http %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return "", err
	}

	var doc struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return "", err
	}

	available := map[string]bool{}
	var names []string
	for _, m := range doc.Data {
		if m.ID != "" {
			available[m.ID] = true
			names = append(names, m.ID)
		}
	}
	if len(names) == 0 {
		return "", errors.New("catalog empty")
	}
	for _, p := range s.Preferred {
		if available[p] {
			return p, nil
		}
	}
	if s.FallbackRe != "" {
		low := strings.ToLower(s.FallbackRe)
		for _, n := range names {
			if strings.Contains(strings.ToLower(n), low) {
				return n, nil
			}
		}
	}
	return "", errors.New("no model matched")
}

func (s Spec) chat(ctx context.Context, key, model string) (int, error) {
	payload := map[string]any{
		"model":      model,
		"messages":   []map[string]string{{"role": "user", "content": "Reply with exactly: PONG"}},
		"max_tokens": 16,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return 0, err
	}

	req, err := http.NewRequestWithContext(ctx, "POST", s.Base+"/chat/completions", bytes.NewReader(raw))
	if err != nil {
		return 0, err
	}
	// All four gateways accept Bearer. FreeAIapikey accepts nothing else.
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "harvester/1.0")

	resp, err := verify.Client().Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	return resp.StatusCode, nil
}
