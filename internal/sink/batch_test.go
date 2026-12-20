package sink

import (
	"testing"
	"time"
)

func TestBatchSizeTrigger(t *testing.T) {
	now := time.Now()
	b := NewBatch[int](3, time.Hour)
	b.Add(now, 1, 2)
	if b.Ready(now) {
		t.Fatal("ready below size and before the age")
	}
	b.Add(now, 3)
	if !b.Ready(now) {
		t.Fatal("not ready at size")
	}
}

func TestBatchAgeTrigger(t *testing.T) {
	now := time.Now()
	b := NewBatch[int](1000, 200*time.Millisecond)
	if b.Ready(now.Add(time.Hour)) {
		t.Fatal("an empty batch is never ready")
	}
	if b.Wait(now) != 200*time.Millisecond {
		t.Fatal("an empty batch waits MaxAge")
	}
	b.Add(now, 1)
	b.Add(now.Add(150*time.Millisecond), 2) // does not restart the clock
	if b.Ready(now.Add(199 * time.Millisecond)) {
		t.Fatal("ready before the age of the first item")
	}
	if got := b.Wait(now.Add(150 * time.Millisecond)); got != 50*time.Millisecond {
		t.Fatalf("Wait = %v, want 50ms", got)
	}
	if !b.Ready(now.Add(200 * time.Millisecond)) {
		t.Fatal("not ready at the age of the first item")
	}
	if b.Wait(now.Add(time.Second)) != 0 {
		t.Fatal("an overdue batch must not wait")
	}
}

func TestBatchReset(t *testing.T) {
	now := time.Now()
	b := NewBatch[int](2, 10*time.Millisecond)
	b.Add(now, 1, 2)
	b.Reset()
	if len(b.Items) != 0 || b.Ready(now.Add(time.Hour)) {
		t.Fatal("a reset batch must be empty and not ready")
	}
	b.Add(now.Add(time.Hour), 3) // the age clock starts again with the next first item
	if b.Ready(now.Add(time.Hour)) {
		t.Fatal("age clock was not restarted")
	}
}
