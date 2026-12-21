// Command generator publishes simulated card transactions to Kafka.
//
// Every flag can also be set with an environment variable GEN_<NAME>, for
// example -fraud-ratio is GEN_FRAUD_RATIO. The flag wins over the variable.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/itsmerizzi/fraud-stream/internal/gen"
)

func main() {
	var (
		broker     = flag.String("broker", "localhost:9092", "Kafka bootstrap addresses, comma separated")
		topic      = flag.String("topic", "transactions", "topic to publish to")
		partitions = flag.Int("partitions", 12, "partitions, used only when the topic is created")
		cards      = flag.Int("cards", 1_000_000, "card pool size")
		rate       = flag.Float64("rate", 0, "target events per second (0 = as fast as possible)")
		duration   = flag.Duration("duration", 0, "stop after this long (0 = no limit)")
		count      = flag.Int("count", 0, "stop after this many events (0 = no limit)")
		fraud      = flag.Float64("fraud-ratio", 0.01, "fraction of events that belong to an injected fraud pattern")
		seed       = flag.Uint64("seed", 0, "random seed (0 = pick one from the clock)")

		linger      = flag.Duration("linger", 5*time.Millisecond, "producer linger: how long to wait to fill a batch")
		batchBytes  = flag.Int("batch-bytes", 1<<20, "producer max batch size in bytes")
		compression = flag.String("compression", "lz4", "none, lz4, snappy or zstd")
		acks        = flag.String("acks", "all", "all, leader or none; anything but all turns idempotence off")
		buffered    = flag.Int("max-buffered", 100_000, "records buffered in the client before Produce blocks")
		metrics     = flag.String("metrics-addr", ":2112", "address of the /metrics HTTP server")
	)
	// Environment variables provide the defaults; flags given on the command line win.
	flag.VisitAll(func(f *flag.Flag) {
		name := "GEN_" + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))
		if v, ok := os.LookupEnv(name); ok {
			if err := f.Value.Set(v); err != nil {
				log.Fatalf("%s: %v", name, err)
			}
		}
	})
	flag.Parse()
	if *seed == 0 {
		*seed = uint64(time.Now().UnixNano())
	}
	if *fraud < 0 || *fraud > 1 {
		log.Fatal("fraud-ratio must be between 0 and 1")
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(strings.Split(*broker, ",")...),
		kgo.DefaultProduceTopic(*topic),
		kgo.ProducerLinger(*linger),
		kgo.ProducerBatchMaxBytes(int32(*batchBytes)),
		kgo.MaxBufferedRecords(*buffered),
		kgo.ProducerBatchCompression(compressionCodec(*compression)),
		// Records are keyed by card ID, so the default partitioner keeps each card on one partition.
	}
	switch *acks {
	case "all": // idempotent producer, the franz-go default, needs acks=all
		opts = append(opts, kgo.RequiredAcks(kgo.AllISRAcks()))
	case "leader":
		opts = append(opts, kgo.RequiredAcks(kgo.LeaderAck()), kgo.DisableIdempotentWrite())
	case "none":
		opts = append(opts, kgo.RequiredAcks(kgo.NoAck()), kgo.DisableIdempotentWrite())
	default:
		log.Fatalf("unknown acks %q", *acks)
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := ensureTopic(ctx, cl, *topic, int32(*partitions)); err != nil {
		log.Fatal(err)
	}

	g := gen.New(*seed, *cards, *fraud, time.Now)
	log.Printf("producing to %s/%s: rate=%v cards=%d fraud=%v seed=%d compression=%s acks=%s linger=%v",
		*broker, *topic, *rate, *cards, *fraud, *seed, *compression, *acks, *linger)

	mProduced := promauto.NewCounter(prometheus.CounterOpts{
		Name: "generator_records_produced_total", Help: "Records acknowledged by the broker."})
	mErrors := promauto.NewCounter(prometheus.CounterOpts{
		Name: "generator_produce_errors_total", Help: "Records that failed to produce."})
	http.Handle("/metrics", promhttp.Handler())
	go func() { log.Fatal(http.ListenAndServe(*metrics, nil)) }()

	var acked, failed atomic.Int64
	promise := func(_ *kgo.Record, err error) {
		if err != nil {
			mErrors.Inc()
			if failed.Add(1) <= 5 {
				log.Printf("produce error: %v", err)
			}
			return
		}
		mProduced.Inc()
		acked.Add(1)
	}

	start := time.Now()
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(time.Second)
		defer t.Stop()
		var last int64
		for {
			select {
			case <-done:
				return
			case <-t.C:
				n := acked.Load()
				log.Printf("%d events/s (total %d, errors %d)", n-last, n, failed.Load())
				last = n
			}
		}
	}()

	for i := 0; (*count == 0 || i < *count) && ctx.Err() == nil; i++ {
		if *duration > 0 && time.Since(start) >= *duration {
			break
		}
		if *rate > 0 { // sleep until event i is due; when behind, send without sleeping to catch up
			if d := time.Until(start.Add(time.Duration(float64(i) / *rate * float64(time.Second)))); d > time.Millisecond {
				time.Sleep(d)
			}
		}
		e := g.Next()
		value, _ := json.Marshal(e) // a struct of strings and numbers cannot fail
		rec := &kgo.Record{Key: []byte(e.CardID), Value: value}
		if e.Pattern != "" { // ground truth label; legit events carry no header
			rec.Headers = []kgo.RecordHeader{{Key: "x-injected-pattern", Value: []byte(e.Pattern)}}
		}
		cl.Produce(context.Background(), rec, promise)
	}
	if err := cl.Flush(context.Background()); err != nil {
		log.Printf("flush: %v", err)
	}
	close(done)

	elapsed := time.Since(start)
	n := acked.Load()
	fmt.Printf("summary: sent=%d errors=%d elapsed=%s avg=%.0f events/s\n",
		n, failed.Load(), elapsed.Round(time.Millisecond), float64(n)/elapsed.Seconds())
}

// compression: lz4 is the default because it costs little CPU, which is the
// scarce resource of a single-core generator, and JSON still shrinks a lot.
// zstd compresses better but uses noticeably more CPU; use it when the
// network or disk is the limit.
func compressionCodec(name string) kgo.CompressionCodec {
	switch name {
	case "none":
		return kgo.NoCompression()
	case "lz4":
		return kgo.Lz4Compression()
	case "snappy":
		return kgo.SnappyCompression()
	case "zstd":
		return kgo.ZstdCompression()
	}
	log.Fatalf("unknown compression %q", name)
	return kgo.NoCompression()
}

func ensureTopic(ctx context.Context, cl *kgo.Client, topic string, partitions int32) error {
	res, err := kadm.NewClient(cl).CreateTopic(ctx, partitions, -1, nil, topic) // -1: broker default replication
	if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
		return fmt.Errorf("create topic: %w", err)
	}
	if res.Err != nil && !errors.Is(res.Err, kerr.TopicAlreadyExists) {
		return fmt.Errorf("create topic: %w", res.Err)
	}
	return nil
}
