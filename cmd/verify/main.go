// Command verify reads the whole decisions topic with read_committed isolation
// and reports total decisions, distinct transaction IDs, duplicates and, given
// -sent, how many transactions have no decision. It stops when no record
// arrives for -idle and exits 1 when there are duplicates or missing decisions.
// Use it on a fresh topic: decisions from earlier runs are counted too.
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
	topic := flag.String("topic", "decisions", "decisions topic")
	sent := flag.Int("sent", 0, "transactions the generator sent (0 = do not count missing)")
	idle := flag.Duration("idle", 10*time.Second, "stop after this long without records")
	flag.Parse()

	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*broker, ",")...), kgo.ConsumeTopics(*topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()))
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()

	tally := verify.NewTally()
	bad := 0
	for {
		ctx, cancel := context.WithTimeout(context.Background(), *idle)
		fetches := cl.PollFetches(ctx)
		cancel()
		if fetches.NumRecords() == 0 && ctx.Err() != nil {
			break
		}
		fetches.EachRecord(func(r *kgo.Record) {
			var d struct {
				ID string `json:"transaction_id"`
			}
			if json.Unmarshal(r.Value, &d) != nil || d.ID == "" {
				bad++
				return
			}
			tally.Add(d.ID)
		})
	}
	r := tally.Report(*sent, 5)
	fmt.Printf("decisions=%d distinct=%d duplicates=%d unreadable=%d\n", r.Total, r.Distinct, r.Duplicates, bad)
	for _, id := range r.Examples {
		fmt.Printf("  duplicated: %s\n", id)
	}
	if *sent > 0 {
		fmt.Printf("sent=%d missing=%d\n", *sent, r.Missing)
	}
	if r.Duplicates > 0 || r.Missing > 0 {
		os.Exit(1)
	}
}
