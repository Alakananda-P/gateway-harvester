// Package perplexity verifies Perplexity API keys.
//
// Verification is a real generation call, so "live" here means "usable" - unlike
// ElevenLabs, where a paid tier can still sit at a zero balance.
//
// Behaviour verified against the live API on 2026-12-13:
//   - auth is Authorization: Bearer, endpoint POST /chat/completions
//   - max_tokens has a hard minimum of 16; smaller values return 400
//   - sonar, sonar-pro, sonar-reasoning-pro and sonar-deep-research generate
//   - sonar-reasoning is deprecated and returns 400 invalid_model
//   - a dead key returns 401 invalid_api_key
//   - 200 responses carry x-ratelimit-* headers and usage.cost
package perplexity

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"harvester/internal/verify"
)

func init() {
	verify.Register("perplexity", func() (verify.Verifier, error) {
		return &Verifier{}, nil
	})
}

type Verifier struct{}

func (v *Verifier) Name() string { return "perplexity" }

const endpoint = "https://api.perplexity.ai/chat/completions"

// The API rejects max_tokens below 16 with 400 invalid_request.
const minTokens = 16

// Preferred first, then exactly one fallback. The catalog at /v1/models lists
// vendor-prefixed ids (perplexity/sonar) that differ from the request model
// names, so a fixed preference order is more reliable here than catalog
// matching.
var models = []string{"sonar", "sonar-pro"}

// Verify generation-tests the key.
//
//	200            -> Live
//	401            -> Permanent (revoked or never valid)
//	400 model gone -> one fallback model, then inconclusive
//	429 / other    -> inconclusive, stays re-checkable
func (v *Verifier) Verify(ctx context.Context, key string) verify.Result {
	for i, model := range models {
		res, retryable := v.attempt(ctx, key, model)
		if !retryable {
			return res
		}
		// Only one fallback: if the second model is also gone, stop.
		if i == len(models)-1 {
			return verify.Result{Reason: "model_unavailable"}
		}
	}
	return verify.Result{Reason: "model_unavailable"}
}

// attempt runs one generation call. retryable is true only when the model
// itself was rejected, which is the one case worth another model.
func (v *Verifier) attempt(ctx context.Context, key, model string) (verify.Result, bool) {
	payload, _ := json.Marshal(map[string]any{
		"model":      model,
		"messages":   []map[string]string{{"role": "user", "content": "Reply with exactly: PONG"}},
		"max_tokens": minTokens,
	})

	req, err := http.NewRequestWithContext(ctx, "POST", endpoint, bytes.NewReader(payload))
	if err != nil {
		return verify.Result{Reason: "request_error"}, false
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "harvester/1.0")

	resp, err := verify.Client().Do(req)
	if err != nil {
		return verify.Result{Reason: "network_error"}, false
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))

	switch resp.StatusCode {
	case 200:
		var d struct {
			Model string `json:"model"`
			Usage struct {
				Cost struct {
					TotalCost float64 `json:"total_cost"`
				} `json:"cost"`
			} `json:"usage"`
		}
		_ = json.Unmarshal(body, &d)
		return verify.Result{
			Live: true,
			Info: fmt.Sprintf("model: %s | cost: $%.5f | ratelimit: %s/%s",
				d.Model, d.Usage.Cost.TotalCost,
				resp.Header.Get("x-ratelimit-remaining"),
				resp.Header.Get("x-ratelimit-limit")),
		}, false

	case 401:
		return verify.Result{Permanent: true, Reason: "invalid_api_key"}, false

	case 400:
		if isModelGone(body) {
			return verify.Result{Reason: "model_unavailable"}, true
		}
		return verify.Result{Reason: "bad_request"}, false

	case 429:
		return verify.Result{Reason: "rate_limited"}, false

	default:
		return verify.Result{Reason: fmt.Sprintf("http_%d", resp.StatusCode)}, false
	}
}

func isModelGone(body []byte) bool {
	var e struct {
		Error struct {
			Type string `json:"type"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &e) != nil {
		return false
	}
	return e.Error.Type == "invalid_model"
}
