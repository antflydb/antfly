// Package reauth passes a rejected login fingerprint from connection hooks
// to saved sessions without retaining passwords or importing a driver.
package reauth

import (
	"context"
	"crypto/sha256"
)

type Fingerprint [32]byte

func Of(token string) Fingerprint { return sha256.Sum256([]byte(token)) }

type rejectedKey struct{}

func WithRejected(ctx context.Context, f Fingerprint) context.Context {
	return context.WithValue(ctx, rejectedKey{}, f)
}
func Rejected(ctx context.Context) Fingerprint {
	f, _ := ctx.Value(rejectedKey{}).(Fingerprint)
	return f
}
