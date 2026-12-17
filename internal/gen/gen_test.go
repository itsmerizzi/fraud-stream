package gen

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
)

var t0 = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

func newGen(seed uint64, ratio float64) *Generator {
	return New(seed, 1000, ratio, func() time.Time { return t0 })
}

func take(g *Generator, n int) []Event {
	out := make([]Event, n)
	for i := range out {
		out[i] = g.Next()
	}
	return out
}

func TestDeterministic(t *testing.T) {
	a, b := take(newGen(42, 0.2), 500), take(newGen(42, 0.2), 500)
	for i := range a {
		a[i].ID, b[i].ID = "", "" // the UUID v7 prefix is the wall clock
		if a[i] != b[i] {
			t.Fatalf("event %d differs: %+v vs %+v", i, a[i], b[i])
		}
	}
	if c := take(newGen(43, 0.2), 500); c[0].CardID == a[0].CardID && c[1].CardID == a[1].CardID && c[2].CardID == a[2].CardID {
		t.Error("different seeds gave the same cards")
	}
}

func TestPayloadShape(t *testing.T) {
	for _, e := range take(newGen(1, 0.3), 2000) {
		if id, err := uuid.Parse(e.ID); err != nil || id.Version() != 7 {
			t.Fatalf("transaction id %q is not a UUID v7", e.ID)
		}
		if e.AmountCents <= 0 {
			t.Fatalf("amount %d is not positive", e.AmountCents)
		}
		raw, _ := json.Marshal(e)
		var m map[string]any
		_ = json.Unmarshal(raw, &m)
		if _, leaked := m["Pattern"]; leaked || m["pattern"] != nil {
			t.Fatal("label leaked into the payload")
		}
		// encoding/json decodes numbers as float64; an integer amount survives it exactly.
		if m["amount_cents"].(float64) != float64(e.AmountCents) {
			t.Fatalf("amount not an integer: %s", raw)
		}
	}
}

func TestFraudRatio(t *testing.T) {
	const n = 200_000
	fraud := 0
	for _, e := range take(newGen(7, 0.1), n) {
		if e.Pattern != "" {
			fraud++
		}
	}
	if r := float64(fraud) / n; r < 0.09 || r > 0.11 {
		t.Errorf("fraud ratio %.3f, want about 0.10", r)
	}
}

// patterns returns the contiguous runs of each pattern (ratio 1 means every event is part of one).
func patterns(t *testing.T, pattern string) [][]Event {
	var runs [][]Event
	var cur []Event
	for _, e := range take(newGen(5, 1), 3000) {
		if e.Pattern != pattern {
			if len(cur) > 0 {
				runs, cur = append(runs, cur), nil
			}
			continue
		}
		if len(cur) > 0 && cur[0].CardID != e.CardID {
			runs, cur = append(runs, cur), nil
		}
		cur = append(cur, e)
	}
	if len(cur) > 0 {
		runs = append(runs, cur)
	}
	if len(runs) == 0 {
		t.Fatalf("no %s runs generated", pattern)
	}
	return runs
}

func TestVelocityBurst(t *testing.T) {
	runs := patterns(t, PatternVelocity)
	for _, run := range runs[:len(runs)-1] { // the last run may be cut off by take
		if len(run) != burstLen {
			t.Fatalf("burst has %d events, want %d", len(run), burstLen)
		}
		if span := run[len(run)-1].Timestamp.Sub(run[0].Timestamp); span >= time.Minute {
			t.Fatalf("burst spans %v, want under a minute", span)
		}
	}
}

func TestAmountSpike(t *testing.T) {
	for _, run := range patterns(t, PatternSpike) {
		e := run[0]
		if e.AmountCents < spikeMinFactor*usualAmount(e.CardID) {
			t.Fatalf("spike %d is under %dx the usual %d", e.AmountCents, spikeMinFactor, usualAmount(e.CardID))
		}
	}
	for _, e := range take(newGen(9, 0), 2000) {
		if e.AmountCents >= 2*usualAmount(e.CardID) {
			t.Fatalf("normal amount %d too high for usual %d", e.AmountCents, usualAmount(e.CardID))
		}
	}
}

func TestImpossibleTravel(t *testing.T) {
	cc := map[string]country{}
	for _, c := range countries {
		cc[c.code] = c
	}
	runs := patterns(t, PatternTravel)
	for _, run := range runs[:len(runs)-1] {
		if len(run) != 2 {
			t.Fatalf("travel run has %d events, want 2", len(run))
		}
		a, b := run[0], run[1]
		if d := distanceKm(cc[a.Country], cc[b.Country]); d <= minTravelKm {
			t.Fatalf("%s to %s is only %.0f km", a.Country, b.Country, d)
		}
		if gap := b.Timestamp.Sub(a.Timestamp); gap <= 0 || gap > maxTravelGapMin*time.Minute {
			t.Fatalf("gap %v, want within %d minutes", gap, maxTravelGapMin)
		}
	}
}
