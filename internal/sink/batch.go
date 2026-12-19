// Package sink holds the logic of cmd/sink that does not need Kafka: when a batch is due and
// how rows reach Postgres.
package sink

import "time"

// Batch collects items until it holds Size of them or the first one is MaxAge old,
// whichever comes first. It has no clock and no timer: the caller passes the time in, which
// keeps it testable, and sleeps for Wait.
type Batch[T any] struct {
	Items  []T
	Size   int
	MaxAge time.Duration
	first  time.Time // when the oldest item was added
}

func NewBatch[T any](size int, maxAge time.Duration) *Batch[T] {
	return &Batch[T]{Size: size, MaxAge: maxAge}
}

func (b *Batch[T]) Add(now time.Time, items ...T) {
	if len(items) == 0 {
		return
	}
	if len(b.Items) == 0 {
		b.first = now
	}
	b.Items = append(b.Items, items...)
}

// Ready reports whether the batch must be flushed now.
func (b *Batch[T]) Ready(now time.Time) bool {
	return len(b.Items) >= b.Size || (len(b.Items) > 0 && now.Sub(b.first) >= b.MaxAge)
}

// Wait is how long the caller may wait for more items: the time left until the age trigger,
// or MaxAge when the batch is empty (the age clock starts with the first item).
func (b *Batch[T]) Wait(now time.Time) time.Duration {
	if len(b.Items) == 0 {
		return b.MaxAge
	}
	return max(b.MaxAge-now.Sub(b.first), 0)
}

// Reset empties the batch and keeps its memory.
func (b *Batch[T]) Reset() {
	clear(b.Items) // drop the references so the records can be collected
	b.Items = b.Items[:0]
}
