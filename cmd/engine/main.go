// Command engine consumes transactions, applies the velocity, amount spike and
// impossible travel rules on per-card state kept in memory (mirrored to a
// changelog topic in exactly-once mode) and publishes a decision for every transaction.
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

const (
	patternHeader = "x-injected-pattern"
	modeALO       = "at-least-once"
	modeEOS       = "exactly-once"
)

type transaction struct {
	ID          string    `json:"transaction_id"`
	CardID      string    `json:"card_id"`
	AmountCents int64     `json:"amount_cents"`
	Country     string    `json:"country"`
	Timestamp   time.Time `json:"timestamp"`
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
		broker     = flag.String("broker", "localhost:9092", "Kafka bootstrap addresses, comma separated")
		in         = flag.String("topic", "transactions", "topic to consume")
		out        = flag.String("decisions-topic", "decisions", "topic to publish decisions to")
		group      = flag.String("group", "fraud-engine", "consumer group")
		instance   = flag.String("instance", host, "instance name written in every decision")
		threshold  = flag.Int("velocity-threshold", 5, "transactions on one card that make it suspicious")
		window     = flag.Duration("velocity-window", 60*time.Second, "event-time window of the velocity rule")
		partitions = flag.Int("partitions", 12, "partitions of the input topic, used only if the engine has to create it")
		metrics    = flag.String("metrics-addr", ":2112", "address of the /metrics and /debug/pprof HTTP server")
		mode       = flag.String("mode", modeEOS, "at-least-once (commit offsets after the acks) or exactly-once (Kafka transactions)")
		txnID      = flag.String("transactional-id", "", "transactional ID of exactly-once mode, stable per replica (default fraud-engine-<instance>)")
		changelog  = flag.String("changelog-topic", "engine-state-changelog", "compacted topic with the per-card state (exactly-once mode)")
		spikeX     = flag.Float64("spike-factor", 10, "amount spike: amount above this many times the card's average")
		spikeMin   = flag.Int64("spike-min-history", 5, "amount spike: transactions a card needs before it can be flagged")
		maxKmh     = flag.Float64("travel-max-speed", 900, "impossible travel: km/h above which two countries are too far apart in time")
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
	if *mode != modeEOS && *mode != modeALO {
		log.Fatalf("unknown mode %q", *mode)
	}
	eos := *mode == modeEOS
	if *txnID == "" {
		*txnID = "fraud-engine-" + *instance
	}
	resApproved, resSuspicious := mDecisions.WithLabelValues("approved"), mDecisions.WithLabelValues("suspicious")
	rules := engine.Rules{
		Velocity: engine.Velocity{Threshold: *threshold, Window: *window},
		Spike:    engine.Spike{Factor: *spikeX, MinHistory: *spikeMin},
		Travel:   engine.Travel{MaxKmh: *maxKmh},
	}
	store := engine.NewStore()
	hitCounters := map[string]prometheus.Counter{}
	for _, name := range []string{engine.RuleVelocity, engine.RuleSpike, engine.RuleTravel} {
		hitCounters[name] = mRuleHits.WithLabelValues(name)
	}
	serveMetrics(*metrics)
	promauto.NewGaugeFunc(prometheus.GaugeOpts{Name: "engine_cards_in_state", Help: "Cards with state in this replica."},
		func() float64 { return float64(store.Cards()) })

	opts := []kgo.Opt{
		kgo.SeedBrokers(strings.Split(*broker, ",")...),
		kgo.ConsumerGroup(*group),
		kgo.ConsumeTopics(*in),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(), // a rebalance never runs while a batch is being processed
		kgo.ProducerLinger(5 * time.Millisecond),
		kgo.ProducerBatchCompression(kgo.Lz4Compression()),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// Changelog partition N holds exactly the cards of transactions partition N, so every
		// record is produced to the partition it was consumed from (not left to the hash).
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		// Fetching of the new partitions starts only when this callback returns, so restoring
		// here means no record is processed before its card's state is back.
		kgo.OnPartitionsAssigned(func(ctx context.Context, c *kgo.Client, m map[string][]int32) {
			store.Assign(m[*in])
			if len(m[*in]) > 0 { // cooperative rebalances call back with empty sets too
				mRebalances.WithLabelValues("gained").Inc()
				log.Printf("rebalance: gained partitions %v", m[*in])
				if eos {
					start := time.Now()
					if err := restore(ctx, c, *broker, *changelog, m[*in], store); err != nil {
						log.Fatalf("restore state of partitions %v: %v", m[*in], err)
					}
					log.Printf("restore: partitions %v done in %v, %d cards in state", m[*in], time.Since(start).Round(time.Millisecond), store.Cards())
				}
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
	}
	var (
		cl   *kgo.Client
		sess *kgo.GroupTransactSession // exactly-once only
		err  error
	)
	if eos {
		// The session aborts the transaction when a rebalance happens before it ends; an abort
		// rewinds the consumer to the committed offsets, so the batch is read and decided again.
		sess, err = kgo.NewGroupTransactSession(append(opts, kgo.TransactionalID(*txnID), kgo.RequireStableFetchOffsets())...)
		if err == nil {
			cl = sess.Client()
		}
	} else {
		cl, err = kgo.NewClient(opts...)
	}
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	changelogTopic := ""
	if eos { // at-least-once keeps its state in memory only, as in phase 2: no changelog, no restore
		changelogTopic = *changelog
	}
	if err := ensureTopics(ctx, cl, *in, *out, changelogTopic, int32(*partitions)); err != nil {
		log.Fatal(err)
	}
	log.Printf("engine %s: mode=%s group=%s %s -> %s, changelog %q, velocity %d in %v, spike %.0fx after %d, travel %.0f km/h",
		*instance, *mode, *group, *in, *out, changelogTopic, *threshold, *window, *spikeX, *spikeMin, *maxKmh)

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
		if eos {
			if fetches.NumRecords() == 0 { // no transaction for an empty poll
				sess.AllowRebalance()
				continue
			}
			if err := sess.Begin(); err != nil {
				log.Fatalf("begin transaction: %v", err)
			}
		}

		var records []*kgo.Record
		var produceFailed atomic.Bool
		var createdAt []time.Time // exactly-once: latency is measured when the transaction commits
		var nApproved, nSuspicious float64
		hits := map[string]float64{} // counted when the batch commits, like the decisions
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
			card := store.Touch(r.Partition, tx.CardID, tx.Timestamp)
			if fired := rules.Apply(card, engine.Event{AmountCents: tx.AmountCents, Country: tx.Country, Time: tx.Timestamp}); fired != nil {
				d.Decision, d.Rules = "suspicious", fired
				for _, name := range fired {
					hits[name]++
				}
				suspicious.Add(1)
			}
			value, _ := json.Marshal(d) // plain strings and times cannot fail
			rec := &kgo.Record{Topic: *out, Key: []byte(tx.CardID), Value: value, Partition: r.Partition}
			for _, h := range r.Headers { // pass-through label for evaluation; the rules never read it
				if h.Key == patternHeader {
					rec.Headers = append(rec.Headers, h)
				}
			}
			created, result := r.Timestamp, resApproved
			if d.Decision == "suspicious" {
				result = resSuspicious
			}
			if eos {
				sess.Produce(context.Background(), rec, func(_ *kgo.Record, err error) {
					if err != nil {
						produceFailed.Store(true) // the batch is aborted and decided again
					}
				})
				createdAt = append(createdAt, created)
				if d.Decision == "suspicious" {
					nSuspicious++
				} else {
					nApproved++
				}
			} else {
				cl.Produce(context.Background(), rec, func(_ *kgo.Record, err error) {
					if err != nil {
						log.Fatalf("produce decision: %v", err)
					}
					result.Inc()
					mLatency.Observe(time.Since(created).Seconds())
				})
			}
			processed.Add(1)
		})
		nChangelog := 0
		if eos {
			// Every card this batch changed goes to the changelog once, with its final state, in the
			// same transaction as the decisions and the offsets.
			store.Dirty(func(part int32, id string, c *engine.Card) {
				sess.Produce(context.Background(), &kgo.Record{Topic: *changelog, Partition: part, Key: []byte(id), Value: c.Encode(make([]byte, 0, 64))},
					func(_ *kgo.Record, err error) {
						if err != nil {
							produceFailed.Store(true)
						}
					})
				nChangelog++
			})
		}
		store.Unlock()
		if time.Since(lastSweep) > 10*time.Second {
			store.Sweep(rules.Velocity)
			lastSweep = time.Now()
		}

		if eos {
			// Decisions and offsets commit together or not at all. The session flushes first and
			// aborts instead of committing when a rebalance happened. Any error from End is
			// fatal: the client says the transactional ID can no longer be used.
			commit := kgo.TryCommit
			if produceFailed.Load() {
				commit = kgo.TryAbort
			}
			committed, err := sess.End(context.Background(), commit)
			if err != nil {
				log.Fatalf("end transaction: %v", err)
			}
			if committed {
				store.Commit()
				mTxns.WithLabelValues("committed").Inc()
				mChangelog.Add(float64(nChangelog))
				resApproved.Add(nApproved)
				resSuspicious.Add(nSuspicious)
				for name, n := range hits {
					hitCounters[name].Add(n)
				}
				for _, t := range createdAt {
					mLatency.Observe(time.Since(t).Seconds())
				}
			} else {
				store.Abort() // before AllowRebalance: the batch is read again and must not count twice
				mTxns.WithLabelValues("aborted").Inc()
				log.Printf("transaction aborted (rebalance or produce error), the batch of %d records will be read again", len(records))
			}
			sess.AllowRebalance()
			continue
		}
		store.Commit() // at-least-once has no transaction to abort
		for name, n := range hits {
			hitCounters[name].Add(n)
		}

		// Commit only once the broker acknowledged every decision. A crash between the
		// last ack and the commit makes the batch run again: duplicates are possible.
		if err := cl.Flush(context.Background()); err != nil {
			log.Fatalf("flush: %v", err)
		}
		if err := cl.CommitRecords(context.Background(), records...); err != nil {
			log.Printf("commit: %v", err)
		}
		cl.AllowRebalance()
	}
}

func ensureTopics(ctx context.Context, cl *kgo.Client, in, out, changelog string, partitions int32) error {
	adm := kadm.NewClient(cl)
	create := func(topic string, n int32, configs map[string]*string) error {
		res, err := adm.CreateTopic(ctx, n, -1, configs, topic) // -1: broker default replication
		if err == nil {
			err = res.Err
		}
		if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("create %s: %w", topic, err)
		}
		return nil
	}
	if err := create(in, partitions, nil); err != nil {
		return err
	}
	// A topic created a moment ago can still show no partitions (replicated cluster: the metadata
	// reaches the other brokers a little later), so ask again for a few seconds.
	var n int32
	for i := 0; i < 20 && n == 0; i++ {
		details, err := adm.ListTopics(ctx, in)
		if err != nil {
			return err
		}
		// Same partition count as the input, so a card keeps its partition number end to end.
		n = int32(len(details[in].Partitions))
		if n == 0 {
			time.Sleep(500 * time.Millisecond)
		}
	}
	if err := create(out, n, nil); err != nil {
		return err
	}
	if changelog == "" {
		return nil
	}
	compact := "compact"
	return create(changelog, n, map[string]*string{"cleanup.policy": &compact})
}
