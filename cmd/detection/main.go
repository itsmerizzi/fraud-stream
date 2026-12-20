// Command detection reads the whole decisions topic and compares the engine's
// decisions with the generator's x-injected-pattern label (the ground truth).
// For every pattern it prints the transactions flagged and missed, the injected
// instances caught (an instance is one card and pattern; caught when any of its
// transactions was flagged) and the rules that fired; for legit transactions it
// prints the false positive rate. It stops when no record arrives for -idle.
// Use it on a fresh topic: records from earlier runs are counted too.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"sort"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type count struct {
	flagged, total int
	rules          map[string]int
	instances      map[string]bool // card -> any transaction flagged
}

func newCount() *count { return &count{rules: map[string]int{}, instances: map[string]bool{}} }

func main() {
	broker := flag.String("broker", "localhost:9092", "Kafka bootstrap addresses, comma separated")
	topic := flag.String("topic", "decisions", "decisions topic")
	idle := flag.Duration("idle", 5*time.Second, "stop after this long without records")
	flag.Parse()

	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*broker, ",")...), kgo.ConsumeTopics(*topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchIsolationLevel(kgo.ReadCommitted()))
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()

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
				CardID   string   `json:"card_id"`
				Decision string   `json:"decision"`
				Rules    []string `json:"rules"`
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
				c = newCount()
				byPattern[pattern] = c
			}
			c.total++
			flagged := d.Decision == "suspicious"
			if flagged {
				c.flagged++
				for _, rule := range d.Rules {
					c.rules[rule]++
				}
			}
			c.instances[d.CardID] = c.instances[d.CardID] || flagged
		})
	}

	fmt.Printf("%-18s %10s %10s %10s %9s   %s\n", "pattern", "total", "flagged", "missed", "flagged%", "instances caught / injected; rules fired")
	for _, p := range []string{"velocity_burst", "amount_spike", "impossible_travel", ""} {
		c := byPattern[p]
		if c == nil {
			c = newCount()
		}
		var rules []string
		for rule, n := range c.rules {
			rules = append(rules, fmt.Sprintf("%s=%d", rule, n))
		}
		sort.Strings(rules)
		pct := 0.0
		if c.total > 0 {
			pct = 100 * float64(c.flagged) / float64(c.total)
		}
		if p == "" { // for legit, flagged is a false positive
			fmt.Printf("%-18s %10d %10d %10s %8.2f%%   false positive rate; %s\n", "legit", c.total, c.flagged, "-", pct, strings.Join(rules, " "))
			continue
		}
		caught := 0
		for _, f := range c.instances {
			if f {
				caught++
			}
		}
		fmt.Printf("%-18s %10d %10d %10d %8.2f%%   %d / %d; %s\n", p, c.total, c.flagged, c.total-c.flagged, pct, caught, len(c.instances), strings.Join(rules, " "))
	}
}
