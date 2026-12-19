package verify

// Investigations is the outcome of checking that every suspicious transaction ended with
// exactly one result or exactly one dead-letter entry.
type Investigations struct {
	Suspicious   int // distinct suspicious transactions in decisions
	Results      int // suspicious transactions with at least one result
	DLQ          int // suspicious transactions with at least one DLQ entry (and no result)
	Both         int // with a result and a DLQ entry: a violation
	Missing      int // with neither: a violation (lost)
	Unknown      int // results or DLQ entries for a transaction that is not suspicious: a violation
	ExtraResults int // result records beyond the first of each transaction (a replay after a crash)
	ExtraDLQ     int // same for the DLQ
}

// CheckInvestigations compares the suspicious transaction IDs with the tallies of the
// results topic and of the DLQ topic.
func CheckInvestigations(suspicious map[string]bool, results, dlq *Tally) Investigations {
	r := Investigations{Suspicious: len(suspicious)}
	for id := range suspicious {
		res, d := results.counts[id], dlq.counts[id]
		switch {
		case res > 0 && d > 0:
			r.Both++
		case res > 0:
			r.Results++
		case d > 0:
			r.DLQ++
		default:
			r.Missing++
		}
	}
	for _, t := range []*Tally{results, dlq} {
		for id := range t.counts {
			if !suspicious[id] {
				r.Unknown++
			}
		}
	}
	r.ExtraResults = results.total - len(results.counts)
	r.ExtraDLQ = dlq.total - len(dlq.counts)
	return r
}
