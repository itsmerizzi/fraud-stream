// Package verify counts decisions per transaction ID to prove nothing was
// decided twice or skipped.
package verify

// Tally counts how many decisions each transaction ID received.
type Tally struct {
	counts map[string]int
	total  int
}

func NewTally() *Tally { return &Tally{counts: map[string]int{}} }

func (t *Tally) Add(id string) {
	t.counts[id]++
	t.total++
}

// Report is the outcome of a verification.
type Report struct {
	Total      int      // decisions read
	Distinct   int      // different transaction IDs
	Duplicates int      // decisions beyond the first one of each ID
	Examples   []string // up to maxExamples IDs that have more than one decision
	Missing    int      // sent - distinct, never negative; only meaningful when sent > 0
}

// Report summarises the tally. sent is the number of transactions the generator
// published (0 = unknown). Every decision is assumed to belong to a sent
// transaction, so use a fresh topic.
func (t *Tally) Report(sent, maxExamples int) Report {
	r := Report{Total: t.total, Distinct: len(t.counts), Duplicates: t.total - len(t.counts)}
	for id, n := range t.counts {
		if n > 1 && len(r.Examples) < maxExamples {
			r.Examples = append(r.Examples, id)
		}
	}
	if sent > r.Distinct {
		r.Missing = sent - r.Distinct
	}
	return r
}
