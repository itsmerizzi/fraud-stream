// Command detection reads the whole decisions topic and compares the engine's
// decisions with the generator's x-injected-pattern label (the ground truth).
// It stops when no record arrives for -idle. Use it on a fresh topic: records
// from earlier runs are counted too.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	broker := flag.String("broker", "localhost:9092", "Kafka bootstrap address")
	topic := flag.String("topic", "decisions", "decisions topic")
	idle := flag.Duration("idle", 5*time.Second, "stop after this long without records")
	flag.Parse()

	cl, err := kgo.NewClient(kgo.SeedBrokers(*broker), kgo.ConsumeTopics(*topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchIsolationLevel(kgo.ReadCommitted()))
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()

	type count struct{ flagged, total int }
	byPattern := map[string]*count{} // "" is legit
	for {
		ctx, cancel := context.WithTimeout(context.Background(), *idle)
		fetches := cl.PollFetches(ctx)
		cancel()
		if fetches.NumRecords() == 0 && ctx.Err() != nil {
			break
		}
		fetches.EachRecord(func(r *kgo.Record) {
			var d struct {
				Decision string `json:"decision"`
			}
			if json.Unmarshal(r.Value, &d) != nil {
				return
			}
			pattern := ""
			for _, h := range r.Headers {
				if h.Key == "x-injected-pattern" {
					pattern = string(h.Value)
				}
			}
			c := byPattern[pattern]
			if c == nil {
				c = &count{}
				byPattern[pattern] = c
			}
			c.total++
			if d.Decision == "suspicious" {
				c.flagged++
			}
		})
	}
	for _, p := range []string{"velocity_burst", "amount_spike", "impossible_travel", ""} {
		c := byPattern[p]
		if c == nil {
			c = &count{}
		}
		name := p
		if p == "" {
			name = "legit"
		}
		fmt.Printf("%-18s total=%-9d flagged=%-9d missed=%d\n", name, c.total, c.flagged, c.total-c.flagged)
	}
}
