// Package freeaiapikey verifies FreeAIapikey gateway keys.
//
// The gateway pools unused upstream credits, so a live-looking key often hits
// an empty pool (503) rather than an auth error. That is a working credential
// waiting for traffic, not a dead one.
package freeaiapikey

import (
	"context"

	"harvester/internal/gateway"
	"harvester/internal/verify"
)

func init() {
	verify.Register("freeaiapikey", func() (verify.Verifier, error) {
		return &Verifier{}, nil
	})
}

type Verifier struct{}

func (v *Verifier) Name() string { return "freeaiapikey" }

var spec = gateway.Spec{
	Name: "freeaiapikey",
	Base: "https://api.freeaiapikey.com/v1",
	Preferred: []string{
		"anthropic/claude-opus-4.7",
		"anthropic/claude-sonnet-5",
		"openai/gpt-5.6-sol",
		"MoonshotAI/kimi-k3",
	},
	Catalog:    "https://api.freeaiapikey.com/v1/models",
	FallbackRe: "claude",
}

func (v *Verifier) Verify(ctx context.Context, key string) verify.Result {
	return spec.Verify(ctx, key)
}
