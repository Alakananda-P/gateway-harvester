// Package anyapi verifies AnyAPI gateway keys.
//
// AnyAPI carries no Claude or GPT models, and its free tier is a shared daily
// cap, so a 429 here says nothing about the key. The catalog also requires
// auth, so model resolution falls back to the static list.
package anyapi

import (
	"context"

	"harvester/internal/gateway"
	"harvester/internal/verify"
)

func init() {
	verify.Register("anyapi", func() (verify.Verifier, error) {
		return &Verifier{}, nil
	})
}

type Verifier struct{}

func (v *Verifier) Name() string { return "anyapi" }

var spec = gateway.Spec{
	Name: "anyapi",
	Base: "https://api.anyapi.ai/v1",
	Preferred: []string{
		"google/gemini-2.5-flash-lite",
		"google/gemini-3.6-flash",
		"respan/span-01-lite",
		"convai/laya",
	},
	Catalog:    "https://api.anyapi.ai/v1/models",
	FallbackRe: "gemini",
}

func (v *Verifier) Verify(ctx context.Context, key string) verify.Result {
	return spec.Verify(ctx, key)
}
