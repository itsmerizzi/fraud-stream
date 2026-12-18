// Package engine holds the rules engine state and rules.
//
// State is kept per partition: the partition that a card hashes to is the only
// one that ever carries its events, so whoever owns the partition owns the
// card's state. The cmd/engine binary mirrors every change of that state into a
// compacted changelog topic (same transaction as the decisions) and reads it
// back when it is assigned a partition.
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

// Card is everything the rules remember about one card.
type Card struct {
	Times   []int64 // Unix ns of the events inside the velocity window, sorted ascending; no pointers, so the GC skips them
	N       int64   // transactions counted in Avg
	Avg     float64 // running mean amount in cents
	Country string  // country of the newest transaction
	Last    int64   // Unix ns of the newest transaction (may be older than Times after eviction), 0 = none
}

func (c *Card) clone() *Card {
	d := *c
	d.Times = slices.Clone(c.Times)
	return &d
}

// Partition is the state of the cards of one partition. Events older than
// Window before the newest event of a card are evicted from Card.Times.
type Partition struct {
	cards  map[string]*Card
	newest int64 // newest event time (Unix ns) seen in the partition, used by Sweep
}

// Observe records a transaction in the card and reports whether the velocity rule fires.
func (v Velocity) Observe(c *Card, t time.Time) bool {
	n, w := t.UnixNano(), int64(v.Window)
	ts := slices.Insert(c.Times, firstAfter(c.Times, n), n) // out-of-order events keep the slice sorted
	// Evict relative to the card's newest event, so a late event cannot resurrect old ones.
	ts = ts[firstAfter(ts, ts[len(ts)-1]-w):]
	c.Times = ts
	return firstAfter(ts, n)-firstAfter(ts, n-w) >= v.Threshold
}

// firstAfter is the index of the first time after t in the sorted slice.
func firstAfter(ts []int64, t int64) int {
	return sort.Search(len(ts), func(i int) bool { return ts[i] > t })
}

// Sweep frees the velocity events of the cards that have none inside the window
// of the partition's newest event. The cards themselves stay: their average amount
// and last country are history that the other rules need.
// shortcut: cards are never forgotten, so memory grows with the cards ever seen; add a TTL when that matters.
func (v Velocity) Sweep(p *Partition) {
	for _, c := range p.cards {
		if n := len(c.Times); n > 0 && c.Times[n-1] <= p.newest-int64(v.Window) {
			c.Times = nil
		}
	}
}

// Cards is the number of cards with state in the partition.
func (p *Partition) Cards() int { return len(p.cards) }

type undoKey struct {
	part int32
	card string
}

// Store maps the partitions this replica owns to their state.
//
// Changes made while a batch is processed are provisional until the batch's
// Kafka transaction ends. Touch saves a copy of every card the first time the
// batch changes it; Abort puts the copies back, so the batch can be read and
// applied again without counting its events twice. Commit forgets the copies.
// This is simpler than staging changes (events of one card inside a batch must
// see each other) and than restoring the partition from the changelog (slow,
// and only needed when state is lost, not when a batch is aborted). The cards
// touched in the batch are also exactly the ones to write to the changelog.
type Store struct {
	mu    sync.Mutex
	parts map[int32]*Partition
	undo  map[undoKey]*Card // card before the open batch changed it; nil if it did not exist
}

func NewStore() *Store {
	return &Store{parts: map[int32]*Partition{}, undo: map[undoKey]*Card{}}
}

// Lock guards the store and the states it hands out; hold it while processing.
func (s *Store) Lock()   { s.mu.Lock() }
func (s *Store) Unlock() { s.mu.Unlock() }

// get returns the state of a partition, creating it when missing. Call with the lock held.
func (s *Store) get(part int32) *Partition {
	p := s.parts[part]
	if p == nil {
		p = &Partition{cards: map[string]*Card{}}
		s.parts[part] = p
	}
	return p
}

// Touch returns the state of a card (created when missing) for the event at time
// t, and remembers what it was before the open batch. Call with the lock held.
func (s *Store) Touch(part int32, id string, t time.Time) *Card {
	p := s.get(part)
	if n := t.UnixNano(); n > p.newest {
		p.newest = n
	}
	c := p.cards[id]
	k := undoKey{part, id}
	if _, seen := s.undo[k]; !seen {
		if c != nil {
			s.undo[k] = c.clone()
		} else {
			s.undo[k] = nil
		}
	}
	if c == nil {
		c = &Card{}
		p.cards[id] = c
	}
	return c
}

// Dirty calls fn for every card the open batch changed, with its current state.
// Call with the lock held.
func (s *Store) Dirty(fn func(part int32, id string, c *Card)) {
	for k := range s.undo {
		if p := s.parts[k.part]; p != nil {
			fn(k.part, k.card, p.cards[k.card])
		}
	}
}

// Commit makes the open batch's changes final.
func (s *Store) Commit() {
	s.mu.Lock()
	defer s.mu.Unlock()
	clear(s.undo)
}

// Abort reverts every card the open batch changed.
func (s *Store) Abort() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, prior := range s.undo {
		p := s.parts[k.part]
		if p == nil { // partition revoked meanwhile
			continue
		}
		if prior == nil {
			delete(p.cards, k.card)
		} else {
			p.cards[k.card] = prior
		}
	}
	clear(s.undo)
}

// Assign creates empty state for newly owned partitions.
func (s *Store) Assign(parts []int32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, part := range parts {
		s.get(part)
	}
}

// Restore sets the state of one card of an owned partition, from the changelog.
func (s *Store) Restore(part int32, id string, c *Card) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.get(part)
	p.cards[id] = c
	if c.Last > p.newest {
		p.newest = c.Last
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

// Sweep frees idle velocity events in every partition.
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

// PartitionCards is the number of cards with state in one partition.
func (s *Store) PartitionCards(part int32) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p := s.parts[part]; p != nil {
		return p.Cards()
	}
	return 0
}

// Card returns a copy of a card's state, for tests and tools.
func (s *Store) Card(part int32, id string) *Card {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p := s.parts[part]; p != nil && p.cards[id] != nil {
		return p.cards[id].clone()
	}
	return nil
}
