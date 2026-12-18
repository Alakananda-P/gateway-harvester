// Package render verifies Render API keys.
//
// A Render key is an account credential, not a meter: it owns the workspaces and
// services behind it. So "live" here means "the key still authenticates and we
// know whose account it is".
//
// Behaviour verified against the live API on 2026-12-13:
//   - auth is Authorization: Bearer, base https://api.render.com/v1
//   - GET /users returns 200 {"id":"usr-...","email":"...","name":"..."}
//   - GET /owners returns the workspaces the key controls
//   - /workspaces, /jobs and /registry-credentials do not exist (404)
//   - a dead, junk or truncated key returns 401 {"message":"Unauthorized"}
//   - live responses carry ratelimit-limit / ratelimit-remaining / ratelimit-reset
//     with a limit of 400 per window
package render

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
	verify.Register("render", func() (verify.Verifier, error) {
		return &Verifier{}, nil
	})
}

type Verifier struct{}

func (v *Verifier) Name() string { return "render" }

const base = "https://api.render.com/v1"

// /users is the cheapest read that still identifies the account. /owners is the
// single fallback for a key that cannot read its own user record.
var endpoints = []string{"/users", "/owners"}

// Render allows 400 requests per window. A 429 is inconclusive, and the url
// cache is permanent, so an unthrottled burst would silently drop those keys
// forever. Pace every attempt at a safe fraction of the limit.
const minInterval = 200 * time.Millisecond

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

// Verify checks the key.
//
//	200            -> Live
//	401            -> Permanent (revoked or never valid)
//	403 / 404      -> one fallback endpoint, then inconclusive
//	429 / other    -> inconclusive, stays re-checkable
func (v *Verifier) Verify(ctx context.Context, key string) verify.Result {
	for i, ep := range endpoints {
		res, retryable := v.attempt(ctx, key, ep)
		if !retryable {
			return res
		}
		// Only one fallback: if /owners is also unreadable, stop.
		if i == len(endpoints)-1 {
			return verify.Result{Reason: "endpoint_unavailable"}
		}
	}
	return verify.Result{Reason: "endpoint_unavailable"}
}

// attempt reads one endpoint. retryable is true only when the endpoint itself
// was refused, which is the one case worth another endpoint.
func (v *Verifier) attempt(ctx context.Context, key, ep string) (verify.Result, bool) {
	if !pace(ctx) {
		return verify.Result{Reason: "cancelled"}, false
	}

	req, err := http.NewRequestWithContext(ctx, "GET", base+ep, nil)
	if err != nil {
		return verify.Result{Reason: "request_error"}, false
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "harvester/1.0")

	resp, err := verify.Client().Do(req)
	if err != nil {
		return verify.Result{Reason: "network_error"}, false
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))

	switch resp.StatusCode {
	case 200:
		return verify.Result{
			Live: true,
			Info: fmt.Sprintf("account: %s | ratelimit: %s/%s",
				account(ep, body),
				resp.Header.Get("ratelimit-remaining"),
				resp.Header.Get("ratelimit-limit")),
		}, false

	case 401:
		return verify.Result{Permanent: true, Reason: "unauthorized"}, false

	case 403, 404:
		return verify.Result{Reason: fmt.Sprintf("http_%d", resp.StatusCode)}, true

	case 429:
		return verify.Result{Reason: "rate_limited"}, false

	default:
		return verify.Result{Reason: fmt.Sprintf("http_%d", resp.StatusCode)}, false
	}
}

// account pulls the owner identity out of whichever endpoint answered.
func account(ep string, body []byte) string {
	if ep == "/users" {
		var u struct {
			ID    string `json:"id"`
			Email string `json:"email"`
			Name  string `json:"name"`
		}
		if json.Unmarshal(body, &u) != nil {
			return "unknown"
		}
		switch {
		case u.Email != "" && u.Name != "":
			return fmt.Sprintf("%s <%s>", u.Name, u.Email)
		case u.Email != "":
			return u.Email
		case u.ID != "":
			return u.ID
		}
		return "unknown"
	}

	var owners []struct {
		Owner struct {
			ID    string `json:"id"`
			Name  string `json:"name"`
			Email string `json:"email"`
		} `json:"owner"`
	}
	if json.Unmarshal(body, &owners) != nil || len(owners) == 0 {
		return "unknown"
	}
	o := owners[0].Owner
	if o.Email != "" {
		return fmt.Sprintf("%s <%s>", o.Name, o.Email)
	}
	return o.ID
}
