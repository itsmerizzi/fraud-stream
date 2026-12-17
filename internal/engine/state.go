// Package engine holds the rules engine state and rules.
//
// State is kept per partition: the partition that a card hashes to is the only
// one that ever carries its events, so whoever owns the partition owns the
// card's state. When the partition moves to another replica the state does not
// follow (a later phase restores it from a changelog topic).
package engine

import (
	"slices"
	"sort"
	"sync"
	"time"
)

// Velocity flags a card with Threshold or more transactions inside Window of
// event time: the new event at t counts the events in (t-Window, t].
type Velocity struct {
	Threshold int
	Window    time.Duration
}

// Partition is the state of the cards of one partition: their recent event
// times, sorted ascending. Events older than Window before the newest event
// of a card are evicted.
type Partition struct {
	cards  map[string][]time.Time
	newest time.Time // newest event time seen in the partition, used by Sweep
}

// Observe records a transaction and reports whether the velocity rule fires.
func (v Velocity) Observe(p *Partition, card string, t time.Time) bool {
	ts := p.cards[card]
	ts = slices.Insert(ts, firstAfter(ts, t), t) // out-of-order events keep the slice sorted
	if t.After(p.newest) {
		p.newest = t
	}
	// Evict relative to the card's newest event, so a late event cannot resurrect old ones.
	ts = ts[firstAfter(ts, ts[len(ts)-1].Add(-v.Window)):]
	p.cards[card] = ts
	return firstAfter(ts, t)-firstAfter(ts, t.Add(-v.Window)) >= v.Threshold
}

// firstAfter is the index of the first time after t in the sorted slice.
func firstAfter(ts []time.Time, t time.Time) int {
	return sort.Search(len(ts), func(i int) bool { return ts[i].After(t) })
}

// Sweep drops the cards that have no event inside the window of the partition's
// newest event; without it, cards that never come back would stay forever.
func (v Velocity) Sweep(p *Partition) {
	for card, ts := range p.cards {
		if !ts[len(ts)-1].After(p.newest.Add(-v.Window)) {
			delete(p.cards, card)
		}
	}
}

// Cards is the number of cards with state in the partition.
func (p *Partition) Cards() int { return len(p.cards) }

// Store maps the partitions this replica owns to their state.
type Store struct {
	mu    sync.Mutex
	parts map[int32]*Partition
}

func NewStore() *Store { return &Store{parts: map[int32]*Partition{}} }

// Lock guards the store and the states it hands out; hold it while processing.
func (s *Store) Lock()   { s.mu.Lock() }
func (s *Store) Unlock() { s.mu.Unlock() }

// Get returns the state of a partition, creating it when missing. Call with the lock held.
func (s *Store) Get(part int32) *Partition {
	p := s.parts[part]
	if p == nil {
		p = &Partition{cards: map[string][]time.Time{}}
		s.parts[part] = p
	}
	return p
}

// Assign creates empty state for newly owned partitions.
func (s *Store) Assign(parts []int32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, part := range parts {
		s.Get(part)
	}
}

// Revoke drops the state of partitions that were taken away (or lost) and
// returns how many cards' state was dropped.
func (s *Store) Revoke(parts []int32) (dropped int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, part := range parts {
		if p := s.parts[part]; p != nil {
			dropped += p.Cards()
			delete(s.parts, part)
		}
	}
	return dropped
}

// Sweep evicts idle cards in every partition.
func (s *Store) Sweep(v Velocity) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range s.parts {
		v.Sweep(p)
	}
}

// Cards is the total number of cards with state.
func (s *Store) Cards() (n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range s.parts {
		n += p.Cards()
	}
	return n
}
