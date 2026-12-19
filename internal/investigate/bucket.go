package investigate

import (
	"context"
	"sync"
	"time"
)

// Bucket is a token bucket with an adjustable rate. The rate starts at max (set it
// below the service capacity), drops when the service answers 429 (Slow) and climbs
// back toward max on every success (Ok): multiplicative decrease, additive increase.
type Bucket struct {
	mu       sync.Mutex
	rate     float64 // tokens per second
	max, min float64
	burst    float64
	tokens   float64
	last     time.Time
}

func NewBucket(max float64) *Bucket {
	burst := max / 10
	if burst < 1 {
		burst = 1
	}
	return &Bucket{rate: max, max: max, min: max / 20, burst: burst, tokens: burst, last: time.Now()}
}

func (b *Bucket) refill(now time.Time) {
	b.tokens += now.Sub(b.last).Seconds() * b.rate
	if b.tokens > b.burst {
		b.tokens = b.burst
	}
	b.last = now
}

// Wait blocks until a token is available or ctx ends.
func (b *Bucket) Wait(ctx context.Context) error {
	for {
		b.mu.Lock()
		b.refill(time.Now())
		if b.tokens >= 1 {
			b.tokens--
			b.mu.Unlock()
			return nil
		}
		wait := time.Duration((1 - b.tokens) / b.rate * float64(time.Second))
		b.mu.Unlock()
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Slow halves the rate (never below max/20) after a 429.
func (b *Bucket) Slow() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.rate = max(b.min, b.rate/2)
}

// Ok raises the rate by 1% of max.
func (b *Bucket) Ok() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.rate = min(b.max, b.rate+b.max/100)
}

func (b *Bucket) Rate() float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.rate
}
