package engine

import (
	"testing"
	"time"
)

var t0 = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

func at(sec int) time.Time { return t0.Add(time.Duration(sec) * time.Second) }

func newPart() *Partition { return &Partition{cards: map[string][]time.Time{}} }

var rule = Velocity{Threshold: 5, Window: 60 * time.Second}

func TestVelocityThreshold(t *testing.T) {
	p := newPart()
	for i := 0; i < 4; i++ {
		if rule.Observe(p, "c", at(i)) {
			t.Fatalf("event %d fired below the threshold", i)
		}
	}
	if !rule.Observe(p, "c", at(4)) {
		t.Fatal("5th event in the window must fire")
	}
	if rule.Observe(p, "other", at(5)) {
		t.Fatal("state must be per card")
	}
}

func TestVelocityWindowEdge(t *testing.T) {
	p := newPart()
	for _, s := range []int{0, 10, 20, 30} {
		rule.Observe(p, "c", at(s))
	}
	if !rule.Observe(p, "c", at(59)) { // span 59s < 60s: inside
		t.Fatal("5 events within 59s must fire")
	}
	p = newPart()
	for _, s := range []int{0, 10, 20, 30} {
		rule.Observe(p, "c", at(s))
	}
	if rule.Observe(p, "c", at(60)) { // exactly Window old is out
		t.Fatal("event exactly Window old must not count")
	}
}

func TestVelocityEviction(t *testing.T) {
	p := newPart()
	for i := 0; i < 4; i++ {
		rule.Observe(p, "c", at(i))
	}
	rule.Observe(p, "c", at(1000))
	if n := len(p.cards["c"]); n != 1 {
		t.Fatalf("old events must be evicted, have %d", n)
	}
	rule.Sweep(p) // the newest event is the card's own, so it stays
	if p.Cards() != 1 {
		t.Fatal("active card must survive the sweep")
	}
	rule.Observe(p, "d", at(2000))
	rule.Sweep(p)
	if p.Cards() != 1 {
		t.Fatalf("idle card must be swept, have %d", p.Cards())
	}
}

func TestVelocityOutOfOrder(t *testing.T) {
	p := newPart()
	for _, s := range []int{10, 0, 30, 20} {
		if rule.Observe(p, "c", at(s)) {
			t.Fatal("fired too early")
		}
	}
	// a late event is judged by the events before it in event time: 0, 10, 15 are only 3
	if rule.Observe(p, "c", at(15)) {
		t.Fatal("late event must not fire on its own")
	}
	if !rule.Observe(p, "c", at(31)) { // but it stays in state: 0, 10, 15, 20, 30, 31
		t.Fatal("late event must count for the next ones")
	}
	// a very late event is outside the window of the newest one and counts for nothing
	p = newPart()
	for i := 0; i < 4; i++ {
		rule.Observe(p, "c", at(1000+i))
	}
	if rule.Observe(p, "c", at(0)) {
		t.Fatal("stale event must not fire")
	}
	if len(p.cards["c"]) != 4 {
		t.Fatal("stale event must be evicted")
	}
}

func TestRevokeDropsPartitionState(t *testing.T) {
	s := NewStore()
	s.Assign([]int32{0, 1})
	s.Lock()
	rule.Observe(s.Get(0), "a", at(0))
	rule.Observe(s.Get(0), "b", at(0))
	rule.Observe(s.Get(1), "c", at(0))
	s.Unlock()

	if got := s.Revoke([]int32{0, 7}); got != 2 { // 7 was never owned
		t.Fatalf("dropped %d cards, want 2", got)
	}
	if s.Cards() != 1 {
		t.Fatalf("partition 1 must keep its state, have %d cards", s.Cards())
	}
	s.Assign([]int32{0})
	if s.Cards() != 1 {
		t.Fatal("a regained partition starts empty")
	}
}
