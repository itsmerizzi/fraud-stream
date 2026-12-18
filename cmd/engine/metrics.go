package main

import (
	"log"
	"net/http"
	_ "net/http/pprof" // registers /debug/pprof on the default mux, served with /metrics

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	mConsumed = promauto.NewCounter(prometheus.CounterOpts{
		Name: "engine_records_consumed_total", Help: "Records fetched from the input topic."})
	mDecisions = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "engine_decisions_total", Help: "Decisions acknowledged by the broker, by result."}, []string{"result"})
	// Time from the Kafka record timestamp (set by the generator when it creates the
	// record) to the broker acknowledging the decision.
	mLatency = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "engine_end_to_end_latency_seconds", Help: "Record creation to decision acknowledged.",
		Buckets: prometheus.ExponentialBuckets(0.001, 2, 18)}) // 1 ms .. 131 s
	mBatch = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "engine_batch_size", Help: "Records per poll.", Buckets: prometheus.ExponentialBuckets(1, 4, 10)})
	mRebalances = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "engine_rebalances_total", Help: "Rebalance callbacks that moved partitions, by event."}, []string{"event"})
	mTxns = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "engine_transactions_total", Help: "Kafka transactions ended, by result (exactly-once mode)."}, []string{"result"})
	mDropped = promauto.NewCounter(prometheus.CounterOpts{
		Name: "engine_cards_dropped_total", Help: "Cards whose state was dropped on rebalance."})
	mRestoredCards = promauto.NewCounter(prometheus.CounterOpts{
		Name: "engine_cards_restored_total", Help: "Cards whose state was restored from the changelog."})
	mRestoreCards = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "engine_restore_cards", Help: "Cards restored by the last restore of the partition."}, []string{"partition"})
	mRestoreSeconds = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "engine_restore_duration_seconds", Help: "Time the last restore of the partition took (from the start of the restore of its batch of partitions)."}, []string{"partition"})
	mChangelog = promauto.NewCounter(prometheus.CounterOpts{
		Name: "engine_changelog_records_total", Help: "Card states produced to the changelog in committed transactions."})
	mRuleHits = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "engine_rule_hits_total", Help: "Times a rule fired, by rule (a decision can fire several)."}, []string{"rule"})
)

// serveMetrics exposes /metrics and /debug/pprof on addr.
func serveMetrics(addr string) {
	http.Handle("/metrics", promhttp.Handler())
	go func() { log.Fatal(http.ListenAndServe(addr, nil)) }()
}
