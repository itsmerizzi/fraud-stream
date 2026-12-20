// Command sink writes the decisions and investigation-results topics to Postgres in batches.
//
// It is its own consumer group (read_committed, offsets committed by hand). Records are
// collected until -batch-size or -batch-interval, whichever comes first; then one database
// transaction writes them (strategy -strategy) and only after it committed are the offsets
// committed to Kafka.
//
// Why that gives effectively-once rows. Kafka to Postgres cannot be one atomic step, so the
// order is chosen so that the only possible failure is a repeat, never a loss: commit the
// rows first, the offsets second. A crash between the two makes the next owner of the
// partition read the same records again (at-least-once). The write is idempotent, a row
// whose transaction ID exists is skipped (ON CONFLICT DO NOTHING), so the repeat inserts
// nothing. Delivered at least once plus applied at most once is one row per transaction.
// The reverse order (offsets first) would lose rows on a crash and no idempotence can fix that.
//
// Backpressure. The flush runs in the poll loop: while the database is slow the loop is
// inside the flush, nothing polls, and the client stops fetching once its buffered fetch is
// not consumed. Memory is bounded by the batch (at most -batch-size plus one poll) and the
// client's single buffered fetch; the backlog stays in Kafka and shows as lag.
//
// Every flag can also be set with an environment variable SINK_<NAME>.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/itsmerizzi/fraud-stream/internal/sink"
)

var resultsTopic string // records of this topic go to investigations, all others to decisions

type tp struct {
	topic string
	part  int32
}

func main() {
	var (
		broker      = flag.String("broker", "localhost:9092", "Kafka bootstrap addresses, comma separated")
		group       = flag.String("group", "fraud-sink", "consumer group")
		decisions   = flag.String("decisions-topic", "decisions", "decisions topic")
		results     = flag.String("results-topic", "investigation-results", "investigation results topic")
		dsn         = flag.String("dsn", "postgres://fraud:fraud@localhost:5433/fraud", "Postgres connection string")
		strategy    = flag.String("strategy", "copy", "how rows are written: row, multi or copy")
		batchSize   = flag.Int("batch-size", 5000, "records that trigger a flush")
		batchEvery  = flag.Duration("batch-interval", 200*time.Millisecond, "age of the oldest record that triggers a flush")
		idleExit    = flag.Duration("exit-when-idle", 0, "exit after this long without records, once at least one arrived (0 = never); for benchmarks")
		metricsAddr = flag.String("metrics-addr", ":2112", "address of the /metrics HTTP server")
	)
	flag.VisitAll(func(f *flag.Flag) {
		name := "SINK_" + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))
		if v, ok := os.LookupEnv(name); ok {
			if err := f.Value.Set(v); err != nil {
				log.Fatalf("%s: %v", name, err)
			}
		}
	})
	flag.Parse()
	strat, err := sink.ParseStrategy(*strategy)
	if err != nil {
		log.Fatal(err)
	}
	if *batchSize < 1 {
		log.Fatal("batch-size must be at least 1")
	}
	resultsTopic = *results
	serveMetrics(*metricsAddr)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	pool, err := pgxpool.New(ctx, *dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		log.Fatalf("postgres: %v", err)
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*broker, ",")...),
		kgo.ConsumerGroup(*group),
		kgo.ConsumeTopics(*decisions, *results),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()), // the engine writes decisions in transactions
		kgo.DisableAutoCommit(),                      // offsets are committed after the database commit, below
		kgo.BlockRebalanceOnPoll(),                   // a partition is not taken away while its records are in the batch
	)
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()
	host, _ := os.Hostname()
	log.Printf("sink %s: %s + %s -> postgres, strategy %s, batch %d records or %v", host, *decisions, *results, strat, *batchSize, *batchEvery)

	// A poll returns at most this many records, so the batch never exceeds batch-size + pollMax.
	pollMax := min(*batchSize, 10000)
	batch := sink.NewBatch[*kgo.Record](*batchSize, *batchEvery)
	var (
		records, inserted, batches int64
		firstAt, lastFlush         time.Time
		lastRecord                 = time.Now()
	)
	for ctx.Err() == nil {
		if len(batch.Items) == 0 {
			cl.AllowRebalance()
		}
		wait := batch.Wait(time.Now())
		pctx, cancel := context.WithTimeout(ctx, wait)
		fetches := cl.PollRecords(pctx, pollMax)
		cancel()
		if fetches.IsClientClosed() {
			break
		}
		fetches.EachError(func(t string, p int32, err error) {
			if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
				log.Printf("fetch %s/%d: %v", t, p, err)
			}
		})
		now := time.Now()
		if n := fetches.NumRecords(); n > 0 {
			if firstAt.IsZero() {
				firstAt = now
			}
			lastRecord = now
			batch.Add(now, fetches.Records()...)
			mBuffered.Set(float64(len(batch.Items)))
		} else if *idleExit > 0 && !firstAt.IsZero() && len(batch.Items) == 0 && now.Sub(lastRecord) >= *idleExit {
			break
		}
		if batch.Ready(now) {
			n, ins := flush(ctx, pool, cl, strat, batch.Items)
			records += int64(n)
			inserted += ins
			batches++
			lastFlush = time.Now()
			batch.Reset()
			mBuffered.Set(0)
			cl.AllowRebalance()
		}
	}
	if len(batch.Items) > 0 { // shutting down: a last, bounded attempt so a restart has less to repeat
		fctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		n, ins := flush(fctx, pool, cl, strat, batch.Items)
		cancel()
		records += int64(n)
		inserted += ins
		batches++
		lastFlush = time.Now()
	}
	if !firstAt.IsZero() {
		el := lastFlush.Sub(firstAt).Seconds() // first record to last commit, the idle wait excluded
		fmt.Printf("summary: strategy=%s batch=%d records=%d inserted=%d duplicates=%d batches=%d elapsed=%.2fs rows_per_s=%.0f\n",
			strat, *batchSize, records, inserted, records-inserted, batches, el, float64(records)/el)
	}
}

// flush writes the batch in one transaction, retrying until it works, and then commits the
// offsets. It returns the valid records written and the rows really inserted. It blocks for
// as long as the database does, which is the backpressure.
func flush(ctx context.Context, pool *pgxpool.Pool, cl *kgo.Client, strat sink.Strategy, recs []*kgo.Record) (int, int64) {
	var dec, inv [][]any
	last := make(map[tp]*kgo.Record) // the highest offset per partition: committing it commits the rest
	for _, r := range recs {
		last[tp{r.Topic, r.Partition}] = r // records of a partition arrive in offset order
		var row []any
		var err error
		if r.Topic == resultsTopic {
			if row, err = sink.ParseResult(r.Value); err == nil {
				inv = append(inv, row)
			}
		} else if row, err = sink.ParseDecision(r.Value); err == nil {
			dec = append(dec, row)
		}
		if err != nil {
			mBad.Inc() // skipped, and committed past: it would never parse
		}
	}

	var ins int64
	for try := 0; ; try++ {
		start := time.Now()
		n, err := write(ctx, pool, strat, dec, inv)
		if err == nil {
			mFlush.Observe(time.Since(start).Seconds())
			ins = n
			break
		}
		mFlushErrors.Inc()
		if ctx.Err() != nil {
			return 0, 0 // shutting down: nothing was committed to Kafka, the next run repeats it
		}
		log.Printf("flush of %d records failed (try %d): %v", len(recs), try+1, err)
		select {
		case <-ctx.Done():
			return 0, 0
		case <-time.After(min(time.Duration(try+1)*500*time.Millisecond, 5*time.Second)):
		}
	}
	mBatchRows.Observe(float64(len(recs)))
	mReceived.WithLabelValues("decisions").Add(float64(len(dec)))
	mReceived.WithLabelValues("investigations").Add(float64(len(inv)))

	// Only now, with the rows committed. If this fails or the process dies here, the batch is
	// read again and written again, and the write skips every row that is already there.
	commit := make([]*kgo.Record, 0, len(last))
	for _, r := range last {
		commit = append(commit, r)
	}
	if err := cl.CommitRecords(ctx, commit...); err != nil {
		mCommitErrors.Inc()
		log.Printf("offset commit: %v", err)
	}
	return len(dec) + len(inv), ins
}

func write(ctx context.Context, pool *pgxpool.Pool, strat sink.Strategy, dec, inv [][]any) (int64, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }() // a no-op after Commit
	nd, err := sink.Write(ctx, tx, strat, sink.Decisions, dec)
	if err != nil {
		return 0, err
	}
	ni, err := sink.Write(ctx, tx, strat, sink.Investigations, inv)
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	// Counted after the commit, so a rolled-back try is not counted twice.
	mWritten.WithLabelValues("decisions").Add(float64(nd))
	mWritten.WithLabelValues("investigations").Add(float64(ni))
	return nd + ni, nil
}
