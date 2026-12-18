// Command engine consumes transactions, applies the velocity rule on per-card
// state kept in memory and publishes a decision for every transaction.
//
// Every flag can also be set with an environment variable ENGINE_<NAME>, for
// example -velocity-window is ENGINE_VELOCITY_WINDOW. The flag wins.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/itsmerizzi/fraud-stream/internal/engine"
)

const patternHeader = "x-injected-pattern"

type transaction struct {
	ID        string    `json:"transaction_id"`
	CardID    string    `json:"card_id"`
	Timestamp time.Time `json:"timestamp"`
}

type decision struct {
	TransactionID string    `json:"transaction_id"`
	CardID        string    `json:"card_id"`
	Decision      string    `json:"decision"`
	Rules         []string  `json:"rules"`
	Instance      string    `json:"instance"`
	ProcessedAt   time.Time `json:"processed_at"`
}

func main() {
	host, _ := os.Hostname()
	var (
		broker     = flag.String("broker", "localhost:9092", "Kafka bootstrap address")
		in         = flag.String("topic", "transactions", "topic to consume")
		out        = flag.String("decisions-topic", "decisions", "topic to publish decisions to")
		group      = flag.String("group", "fraud-engine", "consumer group")
		instance   = flag.String("instance", host, "instance name written in every decision")
		threshold  = flag.Int("velocity-threshold", 5, "transactions on one card that make it suspicious")
		window     = flag.Duration("velocity-window", 60*time.Second, "event-time window of the velocity rule")
		partitions = flag.Int("partitions", 12, "partitions of the input topic, used only if the engine has to create it")
		metrics    = flag.String("metrics-addr", ":2112", "address of the /metrics and /debug/pprof HTTP server")
	)
	flag.VisitAll(func(f *flag.Flag) {
		name := "ENGINE_" + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))
		if v, ok := os.LookupEnv(name); ok {
			if err := f.Value.Set(v); err != nil {
				log.Fatalf("%s: %v", name, err)
			}
		}
	})
	flag.Parse()
	resApproved, resSuspicious := mDecisions.WithLabelValues("approved"), mDecisions.WithLabelValues("suspicious")
	rule := engine.Velocity{Threshold: *threshold, Window: *window}
	store := engine.NewStore()
	serveMetrics(*metrics)
	promauto.NewGaugeFunc(prometheus.GaugeOpts{Name: "engine_cards_in_state", Help: "Cards with state in this replica."},
		func() float64 { return float64(store.Cards()) })

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(*broker),
		kgo.ConsumerGroup(*group),
		kgo.ConsumeTopics(*in),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(), // a rebalance never runs while a batch is being processed
		kgo.ProducerLinger(5*time.Millisecond),
		kgo.ProducerBatchCompression(kgo.Lz4Compression()),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
			store.Assign(m[*in])
			if len(m[*in]) > 0 { // cooperative rebalances call back with empty sets too
				mRebalances.WithLabelValues("gained").Inc()
				log.Printf("rebalance: gained partitions %v", m[*in])
			}
		}),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
			n := store.Revoke(m[*in])
			mDropped.Add(float64(n))
			if len(m[*in]) > 0 {
				mRebalances.WithLabelValues("lost").Inc()
				log.Printf("rebalance: lost partitions %v, dropped state of %d cards", m[*in], n)
			}
		}),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
			n := store.Revoke(m[*in])
			mDropped.Add(float64(n))
			mRebalances.WithLabelValues("lost").Inc()
			log.Printf("rebalance: LOST (session expired) partitions %v, dropped state of %d cards", m[*in], n)
		}),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := ensureTopics(ctx, cl, *in, *out, int32(*partitions)); err != nil {
		log.Fatal(err)
	}
	log.Printf("engine %s: group=%s %s -> %s, velocity %d in %v", *instance, *group, *in, *out, *threshold, *window)

	var processed, suspicious, bad atomic.Int64
	go func() {
		t := time.NewTicker(time.Second)
		defer t.Stop()
		var last int64
		for range t.C {
			n := processed.Load()
			log.Printf("%d events/s (total %d, suspicious %d, cards in state %d, bad %d)",
				n-last, n, suspicious.Load(), store.Cards(), bad.Load())
			last = n
		}
	}()

	lastSweep := time.Now()
	for ctx.Err() == nil {
		fetches := cl.PollFetches(ctx)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			break
		}
		fetches.EachError(func(t string, p int32, err error) { log.Printf("fetch %s/%d: %v", t, p, err) })

		var records []*kgo.Record
		mBatch.Observe(float64(fetches.NumRecords()))
		mConsumed.Add(float64(fetches.NumRecords()))
		store.Lock()
		fetches.EachRecord(func(r *kgo.Record) {
			records = append(records, r)
			var tx transaction
			if err := json.Unmarshal(r.Value, &tx); err != nil || tx.CardID == "" {
				bad.Add(1) // skipped and committed; a dead-letter topic comes in a later phase
				return
			}
			d := decision{TransactionID: tx.ID, CardID: tx.CardID, Decision: "approved", Rules: []string{},
				Instance: *instance, ProcessedAt: time.Now().UTC()}
			if rule.Observe(store.Get(r.Partition), tx.CardID, tx.Timestamp) {
				d.Decision, d.Rules = "suspicious", []string{"velocity"}
				suspicious.Add(1)
			}
			value, _ := json.Marshal(d) // plain strings and times cannot fail
			rec := &kgo.Record{Topic: *out, Key: []byte(tx.CardID), Value: value}
			for _, h := range r.Headers { // pass-through label for evaluation; the rules never read it
				if h.Key == patternHeader {
					rec.Headers = append(rec.Headers, h)
				}
			}
			created, result := r.Timestamp, resApproved
			if d.Decision == "suspicious" {
				result = resSuspicious
			}
			cl.Produce(context.Background(), rec, func(_ *kgo.Record, err error) {
				if err != nil {
					log.Fatalf("produce decision: %v", err)
				}
				result.Inc()
				mLatency.Observe(time.Since(created).Seconds())
			})
			processed.Add(1)
		})
		store.Unlock()
		if time.Since(lastSweep) > 10*time.Second {
			store.Sweep(rule)
			lastSweep = time.Now()
		}

		// Commit only once the broker acknowledged every decision. A crash between the
		// last ack and the commit makes the batch run again: duplicates are possible,
		// phase 4 (Kafka transactions) removes them.
		if err := cl.Flush(context.Background()); err != nil {
			log.Fatalf("flush: %v", err)
		}
		if err := cl.CommitRecords(context.Background(), records...); err != nil {
			log.Printf("commit: %v", err)
		}
		cl.AllowRebalance()
	}
}

func ensureTopics(ctx context.Context, cl *kgo.Client, in, out string, partitions int32) error {
	adm := kadm.NewClient(cl)
	create := func(topic string, n int32) error {
		res, err := adm.CreateTopic(ctx, n, -1, nil, topic) // -1: broker default replication
		if err == nil {
			err = res.Err
		}
		if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("create %s: %w", topic, err)
		}
		return nil
	}
	if err := create(in, partitions); err != nil {
		return err
	}
	details, err := adm.ListTopics(ctx, in)
	if err != nil {
		return err
	}
	// Same partition count as the input, so a card keeps its partition number end to end.
	return create(out, int32(len(details[in].Partitions)))
}
