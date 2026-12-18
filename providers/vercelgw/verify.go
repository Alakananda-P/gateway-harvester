// Package vercelgw verifies Vercel AI Gateway keys.
//
// A gateway key answers 403 with customer_verification_required until the
// owning account has a card on file. The key itself is fine, so it is recorded
// as re-checkable rather than dead.
package vercelgw

import (
	"context"

	"harvester/internal/gateway"
	"harvester/internal/verify"
)

func init() {
	verify.Register("vercelgw", func() (verify.Verifier, error) {
		return &Verifier{}, nil
	})
}

type Verifier struct{}

func (v *Verifier) Name() string { return "vercelgw" }

var spec = gateway.Spec{
	Name: "vercelgw",
	Base: "https://ai-gateway.vercel.sh/v1",
	Preferred: []string{
		"anthropic/claude-fable-5",
		"anthropic/claude-haiku-4.5",
		"openai/gpt-4.1",
		"openai/gpt-4o-mini",
	},
	Catalog:    "https://ai-gateway.vercel.sh/v1/models",
	FallbackRe: "claude",
}

func (v *Verifier) Verify(ctx context.Context, key string) verify.Result {
	return spec.Verify(ctx, key)
}
