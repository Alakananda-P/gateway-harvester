// Package elevenlabs verifies ElevenLabs API keys.
//
// This file is the only Go a provider needs: everything mechanical (regexes,
// queries, vault paths) lives in config.yaml.
package elevenlabs

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"harvester/internal/verify"
)

func init() {
	verify.Register("elevenlabs", func() (verify.Verifier, error) {
		return &Verifier{}, nil
	})
}

type Verifier struct{}

func (v *Verifier) Name() string { return "elevenlabs" }

const subscriptionURL = "https://api.elevenlabs.io/v1/user/subscription"

// Verify checks the subscription endpoint.
//
//	200 + paid tier -> Live
//	200 + free tier -> not live, but the credential works, so not permanent
//	401 / 403       -> Permanent (revoked)
//	429 / other     -> inconclusive, stays re-checkable
func (v *Verifier) Verify(ctx context.Context, key string) verify.Result {
	req, err := http.NewRequestWithContext(ctx, "GET", subscriptionURL, nil)
	if err != nil {
		return verify.Result{Reason: "request_error"}
	}
	req.Header.Set("xi-api-key", key)
	req.Header.Set("User-Agent", "harvester/1.0")

	resp, err := verify.Client().Do(req)
	if err != nil {
		return verify.Result{Reason: "network_error"}
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case 200:
		body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if err != nil {
			return verify.Result{Reason: "read_error"}
		}
		var d struct {
			Tier           string `json:"tier"`
			CharacterCount int64  `json:"character_count"`
			CharacterLimit int64  `json:"character_limit"`
		}
		if err := json.Unmarshal(body, &d); err != nil {
			return verify.Result{Reason: "parse_error"}
		}
		if d.Tier == "" || d.Tier == "free" {
			return verify.Result{Reason: "free_tier"}
		}
		return verify.Result{
			Live: true,
			Info: fmt.Sprintf("Tier: %s | credit : %s", d.Tier, human(d.CharacterLimit-d.CharacterCount)),
		}
	case 401, 403:
		return verify.Result{Permanent: true, Reason: "revoked"}
	case 429:
		return verify.Result{Reason: "rate_limited"}
	default:
		return verify.Result{Reason: fmt.Sprintf("http_%d", resp.StatusCode)}
	}
}

// human formats a credit count the way the existing 11lab-paid.txt vault does:
// 9.1m, 482.2k, 500 - with a trailing .0 dropped.
func human(n int64) string {
	sign := ""
	if n < 0 {
		sign = "-"
		n = -n
	}
	switch {
	case n >= 1_000_000:
		return sign + strings.Replace(fmt.Sprintf("%.1fm", float64(n)/1_000_000), ".0m", "m", 1)
	case n >= 1_000:
		return sign + strings.Replace(fmt.Sprintf("%.1fk", float64(n)/1_000), ".0k", "k", 1)
	default:
		return fmt.Sprintf("%s%d", sign, n)
	}
}
