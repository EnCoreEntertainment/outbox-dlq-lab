package domain

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestBackoffMonotonicAndJitterBounds(t *testing.T) {
	base := time.Second
	// Deterministic check for the documented schedule: 1s, 2s, 4s, 8s, 16s.
	wantMin := []time.Duration{
		1 * time.Second, 2 * time.Second, 4 * time.Second,
		8 * time.Second, 16 * time.Second,
	}
	for attempt, want := range wantMin {
		n := attempt + 1
		require.Equal(t, want, BackoffMin(n, base), "min attempt %d", n)
	}

	for attempt := 1; attempt <= 10; attempt++ {
		for _, r := range []float64{0, 0.25, 0.5, 0.75, 0.999} {
			got := BackoffDelay(attempt, base, func() float64 { return r })
			min := BackoffMin(attempt, base)
			max := BackoffMax(attempt, base)
			require.GreaterOrEqual(t, got, min, "attempt=%d r=%v", attempt, r)
			require.LessOrEqual(t, got, max, "attempt=%d r=%v", attempt, r)
			// jitter is at most +20%
			require.LessOrEqual(t, float64(got), float64(min)*1.2+1, "attempt=%d r=%v", attempt, r)
		}
		// Even worst-case jitter of attempt N stays below best-case attempt N+1.
		require.Greater(t, BackoffMin(attempt+1, base), BackoffMax(attempt, base),
			"schedule must be strictly monotonic at attempt %d", attempt)
	}
}

func TestBackoffDefaultRandInBounds(t *testing.T) {
	base := 2 * time.Second
	prevMax := time.Duration(0)
	for attempt := 1; attempt <= 8; attempt++ {
		for i := 0; i < 200; i++ {
			d := BackoffDelay(attempt, base, nil)
			require.GreaterOrEqual(t, d, BackoffMin(attempt, base))
			require.LessOrEqual(t, d, BackoffMax(attempt, base))
		}
		require.Greater(t, BackoffMin(attempt, base), prevMax)
		prevMax = BackoffMax(attempt, base)
	}
}

func TestHMACSignature(t *testing.T) {
	body := []byte(`{"hello":"world"}`)
	sig := SignatureHeader("secret", body)
	require.True(t, VerifySignature("secret", body, sig))
	require.False(t, VerifySignature("other-secret", body, sig))
	require.False(t, VerifySignature("secret", []byte(`{"hello":"tampered"}`), sig))
	require.False(t, VerifySignature("secret", body, "not-a-signature"))
	require.False(t, VerifySignature("secret", body, "sha256=zzzz"))
}
