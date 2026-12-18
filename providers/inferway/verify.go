// Package inferway verifies Inferway API keys.
//
// Verification is an authentication check only: no model is run and no quota is
// spent. A key that answers the model catalog is a working credential.
//
// Behaviour verified against the live API on 2026-12-15:
//   - auth is Authorization: Bearer, base https://api.inferway.ai/v1
//   - GET /v1/models answers 200 for a valid key and 401 for a dead one, and
//     consumes no quota
//   - GET /v1/models also answers 200 with no key at all, so the request is
//     only meaningful because a key is always sent
//   - GET /v1/billing, /v1/usage and /v1/requests answer 401 even for a working
//     key: they are Console endpoints, not API-key endpoints
//   - GET /v1/keys answers 403 endpoint_not_allowed
//   - a dead key returns 401 with either invalid_api_key (well-formed prefix)
//     or "Invalid or expired session" (anything else)
//
// Deliberately not checked: whether the wallet is funded. A chat completion
// would tell that apart, but it spends the key's free daily allowance, so
// funding is left to the caller.
package inferway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"harvester/internal/verify"
)

func init() {
	verify.Register("inferway", func() (verify.Verifier, error) {
		return &Verifier{}, nil
	})
}

type Verifier struct{}

func (v *Verifier) Name() string { return "inferway" }

const endpoint = "https://api.inferway.ai/v1/models"

// No quota is spent, but a 429 would still be inconclusive and the url cache is
// permanent, so keep a light pace.
const minInterval = 100 * time.Millisecond

var (
	paceMu   sync.Mutex
	nextSlot time.Time
)

func pace(ctx context.Context) bool {
	paceMu.Lock()
	now := time.Now()
	slot := nextSlot
	if slot.Before(now) {
		slot = now
	}
	nextSlot = slot.Add(minInterval)
	paceMu.Unlock()

	wait := time.Until(slot)
	if wait <= 0 {
		return true
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// Verify checks that the key authenticates.
//
//	200      -> Live
//	401      -> Permanent (revoked, expired or never valid)
//	403/429  -> inconclusive, stays re-checkable
//	other    -> inconclusive, stays re-checkable
func (v *Verifier) Verify(ctx context.Context, key string) verify.Result {
	if !pace(ctx) {
		return verify.Result{Reason: "cancelled"}
	}

	req, err := http.NewRequestWithContext(ctx, "GET", endpoint, nil)
	if err != nil {
		return verify.Result{Reason: "request_error"}
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "harvester/1.0")

	resp, err := verify.Client().Do(req)
	if err != nil {
		return verify.Result{Reason: "network_error"}
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))

	switch resp.StatusCode {
	case 200:
		var d struct {
			Data []struct {
				ID string `json:"id"`
			} `json:"data"`
		}
		_ = json.Unmarshal(body, &d)
		return verify.Result{
			Live: true,
			Info: fmt.Sprintf("models visible: %d", len(d.Data)),
		}

	case 401:
		return verify.Result{Permanent: true, Reason: "authentication_error"}

	case 403:
		return verify.Result{Reason: "forbidden"}

	case 429:
		return verify.Result{Reason: "rate_limited"}

	default:
		return verify.Result{Reason: fmt.Sprintf("http_%d", resp.StatusCode)}
	}
}
