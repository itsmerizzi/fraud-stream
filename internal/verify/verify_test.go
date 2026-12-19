package verify

import "testing"

func TestCheckInvestigations(t *testing.T) {
	tally := func(ids ...string) *Tally {
		tl := NewTally()
		for _, id := range ids {
			tl.Add(id)
		}
		return tl
	}
	susp := map[string]bool{"a": true, "b": true, "c": true, "d": true, "e": true}
	// a: result (twice, replayed), b: DLQ, c: result and DLQ, d: nothing, e: result; x is not suspicious.
	r := CheckInvestigations(susp, tally("a", "a", "c", "e", "x"), tally("b", "c"))
	want := Investigations{Suspicious: 5, Results: 2, DLQ: 1, Both: 1, Missing: 1, Unknown: 1, ExtraResults: 1}
	if r != want {
		t.Fatalf("got %+v, want %+v", r, want)
	}
}

func TestReport(t *testing.T) {
	tl := NewTally()
	for _, id := range []string{"a", "b", "b", "c", "c", "c"} {
		tl.Add(id)
	}
	r := tl.Report(5, 1)
	if r.Total != 6 || r.Distinct != 3 || r.Duplicates != 3 || r.Missing != 2 || len(r.Examples) != 1 {
		t.Fatalf("unexpected report %+v", r)
	}
	if r := tl.Report(3, 5); r.Missing != 0 || len(r.Examples) != 2 {
		t.Fatalf("sent == distinct must have 0 missing and list both duplicated IDs: %+v", r)
	}
	if r := tl.Report(0, 5); r.Missing != 0 {
		t.Fatalf("unknown sent must not report missing: %+v", r)
	}
}
