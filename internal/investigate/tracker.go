// Package investigate holds the logic of the investigator that does not need Kafka
// or HTTP: offset tracking with out-of-order completions, retry routing, backoff and
// the client-side rate limit.
package investigate

import (
	"sort"
	"sync"
)

// TP is a topic partition.
type TP struct {
	Topic string
	Part  int32
}

// Commit is a new committable position: every record of the partition below Offset
// is finished. It is the offset of the next record to read, as Kafka stores it.
type Commit struct {
	TP     TP
	Offset int64
	Epoch  int32
}

// Tracker decides which offset may be committed when records finish out of order.
//
// Workers finish records in any order, but Kafka stores one offset per partition: "read
// everything below this". Committing the offset of a finished record while an earlier
// one is still running would skip the earlier one if the replica crashed. So the
// committable offset of a partition is the offset of its oldest unfinished record, or,
// when none is unfinished, one past the last record seen. A record counts as finished
// once it is done or handed to a retry topic or the DLQ (the broker acknowledged it).
// A crash can then only repeat work (records between the commit and the crash), never
// skip it.
type Tracker struct {
	mu    sync.Mutex
	parts map[TP]*part
	open  int
}

type part struct {
	high      int64 // one past the highest offset seen
	epoch     int32
	committed int64 // last position handed out, -1 = none
	pending   []entry
}

type entry struct {
	off  int64
	done bool
}

func NewTracker() *Tracker { return &Tracker{parts: map[TP]*part{}} }

func (t *Tracker) part(tp TP) *part {
	p := t.parts[tp]
	if p == nil {
		p = &part{committed: -1}
		t.parts[tp] = p
	}
	return p
}

// watermark is the offset that may be committed; it never goes backwards.
func (p *part) advance(tp TP) (Commit, bool) {
	w := p.high
	if len(p.pending) > 0 {
		w = p.pending[0].off
	}
	if w <= p.committed {
		return Commit{}, false
	}
	p.committed = w
	return Commit{TP: tp, Offset: w, Epoch: p.epoch}, true
}

// Observe registers a fetched record; offsets of a partition must arrive in order. With
// work=true the record stays unfinished until Finish; with work=false (nothing to do)
// it is finished at once. It returns the new committable position, if it moved.
func (t *Tracker) Observe(tp TP, off int64, epoch int32, work bool) (Commit, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	p := t.part(tp)
	p.high, p.epoch = off+1, epoch
	if work {
		p.pending = append(p.pending, entry{off: off})
		t.open++
	}
	return p.advance(tp)
}

// Finish marks a record done, in any order. Unknown records (partition revoked, or a
// second call) are ignored.
func (t *Tracker) Finish(tp TP, off int64) (Commit, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	p := t.parts[tp]
	if p == nil {
		return Commit{}, false
	}
	i := sort.Search(len(p.pending), func(i int) bool { return p.pending[i].off >= off })
	if i == len(p.pending) || p.pending[i].off != off || p.pending[i].done {
		return Commit{}, false
	}
	p.pending[i].done = true
	t.open--
	n := 0
	for n < len(p.pending) && p.pending[n].done {
		n++
	}
	p.pending = p.pending[n:]
	return p.advance(tp)
}

// Open is the number of unfinished records over all partitions.
func (t *Tracker) Open() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.open
}

// Owns reports whether the partition is still tracked, that is, not revoked since its
// records were observed. Workers check it to skip work the next owner will redo.
func (t *Tracker) Owns(tp TP) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.parts[tp] != nil
}

// Drop forgets a partition (revoked): its unfinished records belong to the next owner.
func (t *Tracker) Drop(tp TP) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if p := t.parts[tp]; p != nil {
		for _, e := range p.pending {
			if !e.done {
				t.open--
			}
		}
		delete(t.parts, tp)
	}
}
