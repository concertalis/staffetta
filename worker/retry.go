package worker

import (
	"context"
	"math/rand/v2"
	"time"
)

const (
	defaultConcurrency     = 1
	defaultMessageTimeout  = 30 * time.Second
	defaultLease           = 30 * time.Second
	defaultMaxAttempts     = 5
	defaultRetryBase       = time.Second
	defaultRetryMax        = time.Minute
	defaultShutdownTimeout = 30 * time.Second
	// forcedStopLimit bounds each step of a forced shutdown.
	forcedStopLimit = time.Second
)

// #nosec G404 -- retry jitter does not need cryptographic randomness.
func defaultRandom() float64 { return rand.Float64() }

// backoffDelay returns a capped exponential wait with a random part of up to
// a quarter of the capped wait. It never overflows, however large attempt is.
func backoffDelay(failures int, base, maximum time.Duration, random func() float64) time.Duration {
	if failures < 1 {
		failures = 1
	}
	if base <= 0 {
		base = defaultRetryBase
	}
	if maximum <= 0 {
		maximum = defaultRetryMax
	}
	if base > maximum {
		base = maximum
	}
	delay := base
	for step := 1; step < failures && delay < maximum; step++ {
		if delay > maximum/2 {
			delay = maximum
			break
		}
		delay *= 2
	}
	if delay > maximum {
		delay = maximum
	}
	if random != nil {
		factor := random()
		if factor < 0 {
			factor = 0
		}
		if factor > 1 {
			factor = 1
		}
		jitter := time.Duration(float64(delay) * 0.25 * factor)
		if jitter > 0 && delay <= time.Duration(1<<63-1)-jitter {
			delay += jitter
		}
	}
	return delay
}

func sleepBackoff(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
