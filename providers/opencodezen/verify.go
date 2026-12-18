// Package opencodezen verifies OpenCode Zen gateway keys.
//
// Zen answers 402 for a paid model when the balance is gone and 429 when the
// free allowance is spent. Both are valid credentials, so both stay
// re-checkable rather than landing in the permanent dead file.
package opencodezen

import (
	"context"

	"harvester/internal/gateway"
	"harvester/internal/verify"
)

func init() {
	verify.Register("opencodezen", func() (verify.Verifier, error) {
		return &Verifier{}, nil
	})
}

type Verifier struct{}

func (v *Verifier) Name() string { return "opencodezen" }

var spec = gateway.Spec{
	Name: "opencodezen",
	Base: "https://opencode.ai/zen/v1",
	Preferred: []string{
		"claude-fable-5",
		"claude-haiku-4-5",
		"claude-opus-4-5",
		"gpt-5.1",
	},
	Catalog:    "https://opencode.ai/zen/v1/models",
	FallbackRe: "claude",
}

func (v *Verifier) Verify(ctx context.Context, key string) verify.Result {
	return spec.Verify(ctx, key)
}
