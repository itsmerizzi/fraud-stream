package investigate

import (
	"context"
	"errors"
	"testing"
	"time"
)

var tp = TP{"decisions", 0}

func TestTrackerOutOfOrder(t *testing.T) {
	tr := NewTracker()
	// offsets 0..4; 1 and 3 need work, the rest are approved decisions.
	want := []struct {
		off  int64
		work bool
		c    int64 // expected commit after Observe, -1 = none
	}{{0, false, 1}, {1, true, -1}, {2, false, -1}, {3, true, -1}, {4, false, -1}}
	for _, w := range want {
		c, ok := tr.Observe(tp, w.off, 0, w.work)
		if (ok && c.Offset != w.c) || (!ok && w.c != -1) {
			t.Fatalf("observe %d: got %v %v, want %d", w.off, c, ok, w.c)
		}
	}
	if tr.Open() != 2 {
		t.Fatalf("open = %d", tr.Open())
	}
	// 3 finishes first: 1 is still running, nothing may be committed.
	if c, ok := tr.Finish(tp, 3); ok {
		t.Fatalf("committed %v while offset 1 is unfinished", c)
	}
	// 1 finishes: everything is done, commit jumps to one past the last record seen.
	if c, ok := tr.Finish(tp, 1); !ok || c.Offset != 5 {
		t.Fatalf("got %v %v, want offset 5", c, ok)
	}
	if _, ok := tr.Finish(tp, 1); ok {
		t.Fatal("a second Finish must be ignored")
	}
	if tr.Open() != 0 {
		t.Fatalf("open = %d", tr.Open())
	}
}

func TestTrackerStopsAtOldestUnfinished(t *testing.T) {
	tr := NewTracker()
	for off := int64(0); off < 4; off++ {
		tr.Observe(tp, off, 0, true)
	}
	tr.Finish(tp, 2)
	c, ok := tr.Finish(tp, 0) // 1 and 3 still open: commit up to 1
	if !ok || c.Offset != 1 {
		t.Fatalf("got %v %v, want offset 1", c, ok)
	}
	if c, ok := tr.Finish(tp, 1); !ok || c.Offset != 3 { // 2 was done already, 3 is open
		t.Fatalf("got %v %v, want offset 3", c, ok)
	}
	if c, ok := tr.Finish(tp, 3); !ok || c.Offset != 4 {
		t.Fatalf("got %v %v, want offset 4", c, ok)
	}
}

func TestTrackerPartitionsAreIndependentAndDrop(t *testing.T) {
	tr := NewTracker()
	other := TP{"decisions", 1}
	tr.Observe(tp, 0, 0, true)
	tr.Observe(other, 0, 0, true)
	if c, ok := tr.Finish(other, 0); !ok || c.Offset != 1 || c.TP != other {
		t.Fatalf("got %v %v", c, ok)
	}
	if !tr.Owns(tp) {
		t.Fatal("observed partition must be owned")
	}
	tr.Drop(tp)
	if tr.Owns(tp) {
		t.Fatal("dropped partition must not be owned")
	}
	if tr.Open() != 0 {
		t.Fatalf("open = %d after drop", tr.Open())
	}
	if _, ok := tr.Finish(tp, 0); ok {
		t.Fatal("finish of a dropped partition must be ignored")
	}
}

var pol = Policy{Delays: []time.Duration{2 * time.Second, 8 * time.Second, 30 * time.Second}}

func TestRoute(t *testing.T) {
	cases := []struct {
		attempt int
		ok      bool
		act     Action
		level   int
	}{
		{1, true, Result, 0}, {3, true, Result, 0},
		{1, false, Retry, 1}, {2, false, Retry, 2}, {3, false, Retry, 3},
		{4, false, DLQ, 0}, // 4 = MaxAttempts: nowhere left to retry
	}
	if pol.MaxAttempts() != 4 {
		t.Fatalf("max attempts = %d", pol.MaxAttempts())
	}
	for _, c := range cases {
		if a, l := pol.Route(c.attempt, c.ok); a != c.act || l != c.level {
			t.Errorf("attempt %d ok=%v: got %v level %d, want %v level %d", c.attempt, c.ok, a, l, c.act, c.level)
		}
	}
}

func TestBackoff(t *testing.T) {
	for level, d := range pol.Delays {
		lo, hi := pol.Backoff(level+1, 0), pol.Backoff(level+1, 0.999999)
		if lo != d/2 || hi < d-time.Millisecond || hi > d {
			t.Errorf("level %d: range %v..%v, want %v..%v", level+1, lo, hi, d/2, d)
		}
	}
	if !(pol.Backoff(2, 0.5) > pol.Backoff(1, 0.5) && pol.Backoff(3, 0.5) > pol.Backoff(2, 0.5)) {
		t.Error("delays must grow with the level")
	}
}

func TestParseDelays(t *testing.T) {
	d, err := ParseDelays("2s, 8s,30s")
	if err != nil || len(d) != 3 || d[1] != 8*time.Second {
		t.Fatalf("got %v %v", d, err)
	}
	for _, bad := range []string{"", "x", "2s,-1s"} {
		if _, err := ParseDelays(bad); err == nil {
			t.Errorf("%q must fail", bad)
		}
	}
}

func TestClassify(t *testing.T) {
	cases := []struct {
		status int
		err    error
		want   string
	}{
		{200, nil, OutOK}, {429, nil, Out429}, {500, nil, Out500}, {503, nil, Out500}, {400, nil, OutError},
		{0, context.DeadlineExceeded, OutTimeout}, {0, errors.New("connection reset"), OutError},
	}
	for _, c := range cases {
		if got := Classify(c.status, c.err); got != c.want {
			t.Errorf("status %d err %v: got %s, want %s", c.status, c.err, got, c.want)
		}
	}
}

func TestBucket(t *testing.T) {
	b := NewBucket(100)
	for range 20 {
		b.Slow()
	}
	if r := b.Rate(); r != 5 {
		t.Fatalf("rate after many 429s = %v, want the floor 5", r)
	}
	for range 1000 {
		b.Ok()
	}
	if r := b.Rate(); r != 100 {
		t.Fatalf("rate after recovery = %v, want 100", r)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	n := 0
	for b.Wait(ctx) == nil { // burst 10 now, then 100/s: about 10 + 5 tokens in 50 ms
		n++
	}
	if n < 10 || n > 20 || time.Since(start) < 40*time.Millisecond {
		t.Fatalf("tokens in 50 ms = %d", n)
	}
}
