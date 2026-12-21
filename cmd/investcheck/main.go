// Command investcheck checks the investigation pipeline: every suspicious decision must
// end with exactly one record in investigation-results or one in investigations-dlq.
// It reads the three topics from the start, stops when none has a new record for -idle,
// and exits 1 when a suspicious transaction has no outcome or both, when an outcome has
// no suspicious decision, or (with -strict) when a transaction has more than one record.
// Without -strict the extra copies are only reported: a replica that dies after
// producing a result and before committing its offset makes another replica redo the
// call, and the compacted results topic collapses the copies by key.
// Use it on a fresh stack; data from earlier runs is counted too.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/itsmerizzi/fraud-stream/internal/verify"
)

func main() {
	broker := flag.String("broker", "localhost:9092", "Kafka bootstrap addresses, comma separated")
	decisions := flag.String("decisions", "decisions", "decisions topic")
	results := flag.String("results", "investigation-results", "results topic")
	dlq := flag.String("dlq", "investigations-dlq", "dead-letter topic")
	idle := flag.Duration("idle", 10*time.Second, "stop after this long without records")
	strict := flag.Bool("strict", false, "also fail on more than one record per transaction")
	flag.Parse()

	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*broker, ",")...), kgo.ConsumeTopics(*decisions, *results, *dlq),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()))
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()

	suspicious := map[string]bool{}
	res, dead := verify.NewTally(), verify.NewTally()
	for {
		ctx, cancel := context.WithTimeout(context.Background(), *idle)
		fetches := cl.PollFetches(ctx)
		cancel()
		if fetches.NumRecords() == 0 && ctx.Err() != nil {
			break
		}
		fetches.EachRecord(func(r *kgo.Record) {
			var d struct {
				ID       string `json:"transaction_id"`
				Decision string `json:"decision"`
			}
			if json.Unmarshal(r.Value, &d) != nil || d.ID == "" {
				return
			}
			switch r.Topic {
			case *decisions:
				if d.Decision == "suspicious" {
					suspicious[d.ID] = true
				}
			case *results:
				res.Add(d.ID)
			case *dlq:
				dead.Add(d.ID)
			}
		})
	}
	r := verify.CheckInvestigations(suspicious, res, dead)
	fmt.Printf("suspicious=%d with_result=%d dlq_only=%d both=%d missing=%d unknown=%d\n",
		r.Suspicious, r.Results, r.DLQ, r.Both, r.Missing, r.Unknown)
	fmt.Printf("extra_result_records=%d extra_dlq_records=%d\n", r.ExtraResults, r.ExtraDLQ)
	if r.Missing > 0 || r.Both > 0 || r.Unknown > 0 || (*strict && r.ExtraResults+r.ExtraDLQ > 0) {
		os.Exit(1)
	}
}
