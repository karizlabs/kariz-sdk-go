package kariz

import (
	"context"
	"math/rand/v2"
	"time"
)

// jitter spreads retries by 0.75x to 1.25x of the given duration.
func jitter(d time.Duration) time.Duration {
	return time.Duration(float64(d) * (0.75 + rand.Float64()*0.5))
}

// sleep waits for d or until ctx is done.
func sleep(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

// limit truncates text to at most n runes.
func limit(text string, n int) string {
	runes := []rune(text)
	return string(runes[:min(len(runes), n)])
}
