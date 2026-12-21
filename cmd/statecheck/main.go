// Command statecheck measures how far the engine's decisions are from the ideal:
// it replays the whole transactions topic once, partition by partition in offset
// order, through the same rules with fresh state, and compares what every rule
// would have decided with what the engine published (read_committed). Extra
// flags are false alarms the engine raised (for example by counting the events
// of an aborted batch twice); missed flags are detections lost (for example by
// starting a partition with empty state after a rebalance).
// Use it on a fresh stack, after the engine has caught up, with the engine's rule flags if they were changed.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"hash/fnv"
	"log"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/itsmerizzi/fraud-stream/internal/engine"
)

var ruleNames = []string{engine.RuleVelocity, engine.RuleSpike, engine.RuleTravel}

func main() {
	broker := flag.String("broker", "localhost:9092", "Kafka bootstrap addresses, comma separated")
	in := flag.String("topic", "transactions", "transactions topic")
	out := flag.String("decisions-topic", "decisions", "decisions topic")
	idle := flag.Duration("idle", 10*time.Second, "stop reading after this long without records")
	threshold := flag.Int("velocity-threshold", 5, "as in the engine")
	window := flag.Duration("velocity-window", 60*time.Second, "as in the engine")
	spikeX := flag.Float64("spike-factor", 10, "as in the engine")
	spikeMin := flag.Int64("spike-min-history", 5, "as in the engine")
	maxKmh := flag.Float64("travel-max-speed", 900, "as in the engine")
	flag.Parse()

	rules := engine.Rules{
		Velocity: engine.Velocity{Threshold: *threshold, Window: *window},
		Spike:    engine.Spike{Factor: *spikeX, MinHistory: *spikeMin},
		Travel:   engine.Travel{MaxKmh: *maxKmh},
	}

	// expected: hash of the transaction ID -> bit set of the rules the replay fired.
	expected := map[uint64]uint8{}
	store := engine.NewStore()
	read(*broker, *in, *idle, kgo.ReadUncommitted(), func(r *kgo.Record) {
		var tx struct {
			ID          string    `json:"transaction_id"`
			CardID      string    `json:"card_id"`
			AmountCents int64     `json:"amount_cents"`
			Country     string    `json:"country"`
			Timestamp   time.Time `json:"timestamp"`
		}
		if json.Unmarshal(r.Value, &tx) != nil || tx.CardID == "" {
			return
		}
		store.Lock()
		fired := rules.Apply(store.Touch(r.Partition, tx.CardID, tx.Timestamp), engine.Event{AmountCents: tx.AmountCents, Country: tx.Country, Time: tx.Timestamp})
		store.Unlock()
		expected[hash(tx.ID)] = mask(fired)
	}, store.Commit)
	fmt.Printf("replayed %d transactions\n", len(expected))

	type tally struct{ extra, missed int }
	var per [3]tally
	decisions, unknown, differing := 0, 0, 0
	read(*broker, *out, *idle, kgo.ReadCommitted(), func(r *kgo.Record) {
		var d struct {
			ID    string   `json:"transaction_id"`
			Rules []string `json:"rules"`
		}
		if json.Unmarshal(r.Value, &d) != nil {
			return
		}
		decisions++
		want, ok := expected[hash(d.ID)]
		if !ok {
			unknown++
			return
		}
		got := mask(d.Rules)
		if got != want {
			differing++
		}
		for i := range ruleNames {
			bit := uint8(1) << i
			switch {
			case got&bit != 0 && want&bit == 0:
				per[i].extra++
			case got&bit == 0 && want&bit != 0:
				per[i].missed++
			}
		}
	}, func() {})
	fmt.Printf("decisions=%d (no matching transaction: %d), differing from the replay=%d\n", decisions, unknown, differing)
	for i, name := range ruleNames {
		fmt.Printf("%-18s extra flags (false alarms)=%d  missed flags=%d\n", name, per[i].extra, per[i].missed)
	}
}

func hash(id string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(id))
	return h.Sum64()
}

func mask(rules []string) (m uint8) {
	for _, r := range rules {
		for i, n := range ruleNames {
			if r == n {
				m |= 1 << i
			}
		}
	}
	return m
}

// read calls fn for every record of the topic from the start, and done after every poll, until idle.
func read(broker, topic string, idle time.Duration, isolation kgo.IsolationLevel, fn func(*kgo.Record), done func()) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(broker, ",")...), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchIsolationLevel(isolation))
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()
	for {
		ctx, cancel := context.WithTimeout(context.Background(), idle)
		fetches := cl.PollFetches(ctx)
		cancel()
		if fetches.NumRecords() == 0 && ctx.Err() != nil {
			return
		}
		fetches.EachRecord(fn)
		done()
	}
}
