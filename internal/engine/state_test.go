package engine

import (
	"reflect"
	"testing"
	"time"
)

var t0 = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

func at(sec int) time.Time { return t0.Add(time.Duration(sec) * time.Second) }

var rule = Velocity{Threshold: 5, Window: 60 * time.Second}

func TestVelocityThreshold(t *testing.T) {
	c, other := &Card{}, &Card{}
	for i := 0; i < 4; i++ {
		if rule.Observe(c, at(i)) {
			t.Fatalf("event %d fired below the threshold", i)
		}
	}
	if !rule.Observe(c, at(4)) {
		t.Fatal("5th event in the window must fire")
	}
	if rule.Observe(other, at(5)) {
		t.Fatal("state must be per card")
	}
}

func TestVelocityWindowEdge(t *testing.T) {
	c := &Card{}
	for _, s := range []int{0, 10, 20, 30} {
		rule.Observe(c, at(s))
	}
	if !rule.Observe(c, at(59)) { // span 59s < 60s: inside
		t.Fatal("5 events within 59s must fire")
	}
	c = &Card{}
	for _, s := range []int{0, 10, 20, 30} {
		rule.Observe(c, at(s))
	}
	if rule.Observe(c, at(60)) { // exactly Window old is out
		t.Fatal("event exactly Window old must not count")
	}
}

func TestVelocityEvictionAndSweep(t *testing.T) {
	s := NewStore()
	s.Lock()
	c := s.Touch(0, "c", at(0))
	for i := 0; i < 4; i++ {
		rule.Observe(c, at(i))
	}
	rule.Observe(c, at(1000))
	if n := len(c.Times); n != 1 {
		t.Fatalf("old events must be evicted, have %d", n)
	}
	s.Unlock()
	s.Sweep(rule) // the newest event of the partition is the card's own, so its events stay
	if len(c.Times) != 1 {
		t.Fatal("active card must keep its events")
	}
	s.Lock()
	d := s.Touch(0, "d", at(2000))
	rule.Observe(d, at(2000))
	s.Unlock()
	s.Sweep(rule)
	if len(c.Times) != 0 || len(d.Times) != 1 {
		t.Fatalf("idle card must lose its events, active keep them: %d, %d", len(c.Times), len(d.Times))
	}
	if s.Cards() != 2 {
		t.Fatal("sweep must keep the cards: their average is history")
	}
}

func TestVelocityOutOfOrder(t *testing.T) {
	c := &Card{}
	for _, s := range []int{10, 0, 30, 20} {
		if rule.Observe(c, at(s)) {
			t.Fatal("fired too early")
		}
	}
	// a late event is judged by the events before it in event time: 0, 10, 15 are only 3
	if rule.Observe(c, at(15)) {
		t.Fatal("late event must not fire on its own")
	}
	if !rule.Observe(c, at(31)) { // but it stays in state: 0, 10, 15, 20, 30, 31
		t.Fatal("late event must count for the next ones")
	}
	// a very late event is outside the window of the newest one and counts for nothing
	c = &Card{}
	for i := 0; i < 4; i++ {
		rule.Observe(c, at(1000+i))
	}
	if rule.Observe(c, at(0)) {
		t.Fatal("stale event must not fire")
	}
	if len(c.Times) != 4 {
		t.Fatal("stale event must be evicted")
	}
}

func TestRevokeDropsPartitionState(t *testing.T) {
	s := NewStore()
	s.Assign([]int32{0, 1})
	s.Lock()
	s.Touch(0, "a", at(0))
	s.Touch(0, "b", at(0))
	s.Touch(1, "c", at(0))
	s.Unlock()
	s.Commit()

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
	s.Restore(0, "a", &Card{N: 3, Last: at(5).UnixNano()})
	if s.Cards() != 2 || s.Card(0, "a").N != 3 {
		t.Fatal("restore must bring the card back")
	}
}

// An aborted batch that is read and applied again must leave the state exactly as
// if it had run once; without the undo it would count its events twice.
func TestAbortReplayEqualsSingleRun(t *testing.T) {
	rules := Rules{Velocity: rule, Spike: Spike{Factor: 10, MinHistory: 3}, Travel: Travel{MaxKmh: 900}}
	type ev struct {
		part int32
		card string
		e    Event
	}
	history := []ev{ // earlier committed batch
		{0, "a", Event{10000, "BR", at(0)}}, {0, "a", Event{12000, "BR", at(1)}}, {1, "z", Event{500, "US", at(1)}},
	}
	batch := []ev{ // 5 events on "a" within 60 s: the 5th fires velocity if the 3 below are counted once
		{0, "a", Event{11000, "BR", at(2)}}, {0, "a", Event{10500, "BR", at(3)}}, {0, "a", Event{900000, "BR", at(4)}},
		{0, "new", Event{700, "DE", at(4)}}, {1, "z", Event{600, "JP", at(5)}},
	}
	run := func(s *Store, evs []ev) (out [][]string) {
		s.Lock()
		defer s.Unlock()
		for _, x := range evs {
			out = append(out, rules.Apply(s.Touch(x.part, x.card, x.e.Time), x.e))
		}
		return out
	}
	snapshot := func(s *Store) map[string]*Card {
		m := map[string]*Card{}
		for _, k := range []struct {
			p int32
			c string
		}{{0, "a"}, {0, "new"}, {1, "z"}} {
			m[k.c] = s.Card(k.p, k.c)
		}
		return m
	}

	once := NewStore()
	run(once, history)
	once.Commit()
	wantDecisions := run(once, batch)
	once.Commit()

	replay := NewStore()
	run(replay, history)
	replay.Commit()
	run(replay, batch) // the transaction aborts ...
	replay.Abort()
	gotDecisions := run(replay, batch) // ... and the batch is read again
	replay.Commit()

	if !reflect.DeepEqual(snapshot(once), snapshot(replay)) {
		t.Fatalf("state after abort and replay differs:\n once   %+v\n replay %+v", snapshot(once), snapshot(replay))
	}
	if !reflect.DeepEqual(wantDecisions, gotDecisions) {
		t.Fatalf("decisions differ: %v vs %v", wantDecisions, gotDecisions)
	}
	// sanity: the batch fires something, and aborting twice without a replay leaves the pre-batch state
	if len(wantDecisions[2]) == 0 || snapshot(replay)["new"] == nil {
		t.Fatal("test batch is not exercising the rules")
	}
	run(replay, batch)
	replay.Abort()
	if c := replay.Card(0, "new"); c == nil || c.N != 1 {
		t.Fatalf("abort must revert to the state before the batch, got %+v", c)
	}
	s := NewStore()
	run(s, batch)
	s.Abort()
	if s.Cards() != 0 {
		t.Fatal("abort must delete the cards the batch created")
	}
}
