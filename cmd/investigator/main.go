// Command investigator reads the decisions topic and investigates every suspicious one by
// calling the risk service, which is slow, rate limited and unreliable.
//
// A record that fails goes to a retry topic with a not-before time and is read again from
// there when it is due; after the last attempt it goes to the dead-letter topic. Every
// transaction ends with one record in investigation-results or one in the DLQ.
// Offsets are committed only up to the oldest unfinished record (internal/investigate).
//
// Every flag can also be set with an environment variable INVESTIGATOR_<NAME>.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/itsmerizzi/fraud-stream/internal/investigate"
)

const (
	hAttempt   = "x-attempt"    // attempts already made
	hNotBefore = "x-not-before" // unix milliseconds; a retry record is not worked on before it
	hError     = "x-error"
)

type decision struct {
	TransactionID string `json:"transaction_id"`
	CardID        string `json:"card_id"`
	Decision      string `json:"decision"`
}

type result struct {
	TransactionID  string    `json:"transaction_id"`
	CardID         string    `json:"card_id"`
	Score          float64   `json:"score"`
	Verdict        string    `json:"verdict"`
	Attempts       int       `json:"attempts"`
	LatencyMs      int64     `json:"latency_ms"` // of the call that worked
	InvestigatedAt time.Time `json:"investigated_at"`
	Instance       string    `json:"instance"`
}

type job struct {
	rec     *kgo.Record
	id      string
	card    string
	attempt int // attempts made before this one
}

func main() {
	host, _ := os.Hostname()
	var (
		broker     = flag.String("broker", "localhost:9092", "Kafka bootstrap addresses, comma separated")
		in         = flag.String("topic", "decisions", "topic to read; only suspicious decisions are investigated")
		group      = flag.String("group", "fraud-investigator", "consumer group")
		instance   = flag.String("instance", host, "name written in every result")
		riskURL    = flag.String("risk-url", "http://localhost:8081", "base URL of the risk service")
		inflight   = flag.Int("inflight", 32, "calls to the service in flight at the same time, per replica")
		maxPending = flag.Int("max-pending", 0, "unfinished records (running or waiting) above which fetching pauses; 0 = 4 x inflight")
		rateLimit  = flag.Float64("rate-limit", 80, "calls per second, per replica; keep it below the service capacity")
		timeout    = flag.Duration("timeout", 3*time.Second, "HTTP timeout of one call")
		delays     = flag.String("retry-delays", "2s,8s,30s", "delay of each retry topic; one retry topic and one more attempt per entry")
		retryTopic = flag.String("retry-topic", "investigations-retry", "retry topic prefix; the level is appended (-1, -2, ...)")
		dlqTopic   = flag.String("dlq-topic", "investigations-dlq", "dead-letter topic")
		outTopic   = flag.String("results-topic", "investigation-results", "results topic (compacted, keyed by transaction ID)")
		partitions = flag.Int("partitions", 12, "partitions of the topics this program creates")
		metrics    = flag.String("metrics-addr", ":2112", "address of the /metrics HTTP server")
	)
	flag.VisitAll(func(f *flag.Flag) {
		name := "INVESTIGATOR_" + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))
		if v, ok := os.LookupEnv(name); ok {
			if err := f.Value.Set(v); err != nil {
				log.Fatalf("%s: %v", name, err)
			}
		}
	})
	flag.Parse()
	d, err := investigate.ParseDelays(*delays)
	if err != nil {
		log.Fatal(err)
	}
	pol := investigate.Policy{Delays: d}
	if *maxPending == 0 {
		*maxPending = 4 * *inflight
	}
	if *maxPending < *inflight {
		log.Fatal("max-pending must be at least inflight")
	}
	retryTopics := map[string]int{} // topic -> level
	topics := []string{*in}
	for i := range d {
		t := *retryTopic + "-" + strconv.Itoa(i+1)
		retryTopics[t] = i + 1
		topics = append(topics, t)
	}
	serveMetrics(*metrics)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := ensureTopics(ctx, *broker, int32(*partitions), *in, *dlqTopic, *outTopic, topics[1:]); err != nil {
		log.Fatal(err)
	}

	tr := investigate.NewTracker()
	bucket := investigate.NewBucket(*rateLimit)
	p := &pauser{assigned: map[investigate.TP]bool{}, delayed: map[investigate.TP]bool{}, paused: map[investigate.TP]bool{}}
	var cl *kgo.Client
	var commitMu sync.Mutex // Finish and the commit mark must happen in the same order
	advance := func(c investigate.Commit, moved bool) {
		if moved { // the mark is "this record was handled": the commit is its offset + 1
			cl.MarkCommitRecords(&kgo.Record{Topic: c.TP.Topic, Partition: c.TP.Part, Offset: c.Offset - 1, LeaderEpoch: c.Epoch})
		}
	}
	drop := func(m map[string][]int32) {
		for t, ps := range m {
			for _, part := range ps {
				tp := investigate.TP{Topic: t, Part: part}
				commitMu.Lock()
				tr.Drop(tp)
				commitMu.Unlock()
				p.revoke(tp)
			}
		}
	}
	cl, err = kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*broker, ",")...),
		kgo.ConsumerGroup(*group),
		kgo.ConsumeTopics(topics...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()), // the engine writes decisions in transactions
		kgo.AutoCommitMarks(),
		kgo.AutoCommitInterval(time.Second),
		kgo.ProducerLinger(5*time.Millisecond),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
			for t, ps := range m {
				for _, part := range ps {
					p.assign(investigate.TP{Topic: t, Part: part})
				}
			}
		}),
		kgo.OnPartitionsRevoked(func(ctx context.Context, c *kgo.Client, m map[string][]int32) {
			if err := c.CommitMarkedOffsets(ctx); err != nil {
				log.Printf("commit on revoke: %v", err)
			}
			drop(m)
		}),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, m map[string][]int32) { drop(m) }),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()
	log.Printf("investigator %s: %s -> %s (+%d retry topics, dlq %s), inflight %d, max pending %d, rate limit %.0f/s, timeout %v, delays %v",
		*instance, *in, *outTopic, len(d), *dlqTopic, *inflight, *maxPending, *rateLimit, *timeout, d)

	hc := &http.Client{Timeout: *timeout, Transport: &http.Transport{
		MaxIdleConnsPerHost: *inflight, DialContext: (&net.Dialer{Timeout: time.Second}).DialContext}}

	// The queue never blocks the poll loop: pending stops growing at max-pending (fetching
	// pauses) and one poll adds at most pollMax more.
	const pollMax = 200
	jobs := make(chan job, *maxPending+pollMax)
	// finish runs when the broker acknowledged what the record turned into (result, retry
	// or DLQ record): only then is the record finished and its offset committable.
	finish := func(j job) func(*kgo.Record, error) {
		return func(_ *kgo.Record, err error) {
			if err != nil {
				log.Fatalf("produce for %s: %v", j.id, err) // the record is not committed, a restart redoes it
			}
			commitMu.Lock()
			defer commitMu.Unlock()
			advance(tr.Finish(investigate.TP{Topic: j.rec.Topic, Part: j.rec.Partition}, j.rec.Offset))
		}
	}
	for range *inflight {
		go func() {
			for j := range jobs {
				if ctx.Err() != nil {
					return
				}
				// A revoked partition's records are redone by its next owner: skip them here.
				owned := func() bool { return tr.Owns(investigate.TP{Topic: j.rec.Topic, Part: j.rec.Partition}) }
				work(ctx, hc, *riskURL, bucket, pol, cl, j, *instance, *outTopic, *dlqTopic, *retryTopic, owned, finish(j))
			}
		}()
	}

	go func() { // pause and resume run here too, so a quiet topic does not leave a delayed partition paused
		t := time.NewTicker(50 * time.Millisecond)
		defer t.Stop()
		for range t.C {
			p.sync(cl, tr.Open(), *maxPending)
		}
	}()

	for ctx.Err() == nil {
		fetches := cl.PollRecords(ctx, pollMax)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			break
		}
		fetches.EachError(func(t string, part int32, err error) { log.Printf("fetch %s/%d: %v", t, part, err) })
		skip := map[investigate.TP]bool{} // partitions rewound in this poll
		fetches.EachRecord(func(r *kgo.Record) {
			tp := investigate.TP{Topic: r.Topic, Part: r.Partition}
			if skip[tp] {
				return
			}
			var dec decision
			if err := json.Unmarshal(r.Value, &dec); err != nil || dec.TransactionID == "" {
				mBad.Inc()
				dec = decision{} // nothing to investigate, committed past
			}
			attempt := 0
			if _, isRetry := retryTopics[r.Topic]; isRetry {
				attempt, _ = strconv.Atoi(header(r, hAttempt))
				if ms, _ := strconv.ParseInt(header(r, hNotBefore), 10, 64); time.Until(time.UnixMilli(ms)) > 0 {
					// Not due. Rewind to this record and pause the partition until it is due: the
					// other partitions and the main topic keep flowing.
					cl.SetOffsets(map[string]map[int32]kgo.EpochOffset{r.Topic: {r.Partition: {Epoch: r.LeaderEpoch, Offset: r.Offset}}})
					p.delay(tp, time.UnixMilli(ms))
					skip[tp] = true
					return
				}
			}
			work := dec.Decision == "suspicious"
			commitMu.Lock()
			advance(tr.Observe(tp, r.Offset, r.LeaderEpoch, work))
			commitMu.Unlock()
			if work {
				jobs <- job{rec: r, id: dec.TransactionID, card: dec.CardID, attempt: attempt}
			}
		})
		p.sync(cl, tr.Open(), *maxPending)
	}
	_ = cl.CommitMarkedOffsets(context.Background())
}

func header(r *kgo.Record, key string) string {
	for _, h := range r.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

// work makes one attempt for a job and routes it: result, retry topic or DLQ.
func work(ctx context.Context, hc *http.Client, url string, bucket *investigate.Bucket, pol investigate.Policy,
	cl *kgo.Client, j job, instance, outTopic, dlqTopic, retryTopic string, owned func() bool, done func(*kgo.Record, error)) {
	if bucket.Wait(ctx) != nil || !owned() {
		return
	}
	attempt := j.attempt + 1
	body, _ := json.Marshal(map[string]string{"transaction_id": j.id, "card_id": j.card})
	mBusy.Inc()
	start := time.Now()
	status, score, verdict, err := call(ctx, hc, url, body)
	lat := time.Since(start)
	mBusy.Dec()
	if ctx.Err() != nil || !owned() {
		return
	}
	outcome := investigate.Classify(status, err)
	mCalls.WithLabelValues(outcome).Inc()
	mLatency.Observe(lat.Seconds())
	switch outcome {
	case investigate.OutOK:
		bucket.Ok()
	case investigate.Out429:
		bucket.Slow()
	}

	action, level := pol.Route(attempt, outcome == investigate.OutOK)
	key := []byte(j.id)
	switch action {
	case investigate.Result:
		v, _ := json.Marshal(result{TransactionID: j.id, CardID: j.card, Score: score, Verdict: verdict, Attempts: attempt,
			LatencyMs: lat.Milliseconds(), InvestigatedAt: time.Now().UTC(), Instance: instance})
		mResults.Inc()
		cl.Produce(ctx, &kgo.Record{Topic: outTopic, Key: key, Value: v}, done)
	case investigate.Retry:
		due := time.Now().Add(pol.Backoff(level, rand.Float64()))
		mRetries.WithLabelValues(strconv.Itoa(level)).Inc()
		cl.Produce(ctx, &kgo.Record{Topic: retryTopic + "-" + strconv.Itoa(level), Key: key, Value: j.rec.Value, Headers: []kgo.RecordHeader{
			{Key: hAttempt, Value: []byte(strconv.Itoa(attempt))},
			{Key: hNotBefore, Value: []byte(strconv.FormatInt(due.UnixMilli(), 10))},
			{Key: hError, Value: []byte(outcome)},
		}}, done)
	case investigate.DLQ:
		mDLQ.Inc()
		cl.Produce(ctx, &kgo.Record{Topic: dlqTopic, Key: key, Value: j.rec.Value, Headers: []kgo.RecordHeader{
			{Key: hAttempt, Value: []byte(strconv.Itoa(attempt))},
			{Key: hError, Value: []byte(outcome)},
			{Key: "x-source", Value: []byte(fmt.Sprintf("%s/%d/%d", j.rec.Topic, j.rec.Partition, j.rec.Offset))},
		}}, done)
	}
}

// call asks the service for a score. status is 0 when there was no response.
func call(ctx context.Context, hc *http.Client, url string, body []byte) (status int, score float64, verdict string, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url+"/score", bytes.NewReader(body))
	if err != nil {
		return 0, 0, "", err
	}
	resp, err := hc.Do(req)
	if err != nil {
		return 0, 0, "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, 0, "", nil
	}
	var out struct {
		Score   float64 `json:"score"`
		Verdict string  `json:"verdict"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return 0, 0, "", err // a body that cannot be read counts as a failed call
	}
	return resp.StatusCode, out.Score, out.Verdict, nil
}

// pauser decides which partitions are paused: all the assigned ones while too much work
// is pending (backpressure, with hysteresis), plus single retry partitions whose head
// record is not due yet.
type pauser struct {
	mu       sync.Mutex
	assigned map[investigate.TP]bool
	delayed  map[investigate.TP]bool
	paused   map[investigate.TP]bool // what is paused in the client now
	pressure bool
}

func (p *pauser) assign(tp investigate.TP) { p.mu.Lock(); p.assigned[tp] = true; p.mu.Unlock() }

func (p *pauser) revoke(tp investigate.TP) {
	p.mu.Lock()
	delete(p.assigned, tp)
	delete(p.delayed, tp) // a leftover pause is lifted by the next sync
	p.mu.Unlock()
}

func (p *pauser) delay(tp investigate.TP, due time.Time) {
	p.mu.Lock()
	p.delayed[tp] = true
	p.mu.Unlock()
	time.AfterFunc(time.Until(due), func() { p.mu.Lock(); delete(p.delayed, tp); p.mu.Unlock() })
}

// sync makes the client's paused set match what should be paused. Backpressure starts
// at max pending records and ends at half of it.
func (p *pauser) sync(cl *kgo.Client, open, max int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if open >= max {
		p.pressure = true
	} else if open <= max/2 {
		p.pressure = false
	}
	var pause, resume = map[string][]int32{}, map[string][]int32{}
	want := map[investigate.TP]bool{}
	for tp := range p.delayed {
		want[tp] = true
	}
	if p.pressure {
		for tp := range p.assigned {
			want[tp] = true
		}
	}
	for tp := range want {
		if !p.paused[tp] {
			pause[tp.Topic] = append(pause[tp.Topic], tp.Part)
			p.paused[tp] = true
		}
	}
	for tp := range p.paused {
		if !want[tp] {
			resume[tp.Topic] = append(resume[tp.Topic], tp.Part)
			delete(p.paused, tp)
		}
	}
	if len(pause) > 0 {
		cl.PauseFetchPartitions(pause)
	}
	if len(resume) > 0 {
		cl.ResumeFetchPartitions(resume)
	}
	mPaused.Set(float64(len(p.paused)))
	mPending.Set(float64(open))
}

func ensureTopics(ctx context.Context, broker string, partitions int32, in, dlq, results string, retries []string) error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(broker, ",")...))
	if err != nil {
		return err
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	compact := "compact"
	create := func(topic string, configs map[string]*string) error {
		res, err := adm.CreateTopic(ctx, partitions, -1, configs, topic)
		if err == nil {
			err = res.Err
		}
		if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("create %s: %w", topic, err)
		}
		return nil
	}
	for _, t := range append([]string{in, dlq}, retries...) {
		if err := create(t, nil); err != nil {
			return err
		}
	}
	// Compaction keeps the last result of a transaction ID: a result written twice after a
	// crash collapses to one.
	return create(results, map[string]*string{"cleanup.policy": &compact})
}
