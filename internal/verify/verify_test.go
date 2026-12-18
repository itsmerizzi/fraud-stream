package verify

import "testing"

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
