package main

import (
	"log"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	mReceived = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "sink_rows_received_total", Help: "Rows handed to Postgres, by table, duplicates included."}, []string{"table"})
	mWritten = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "sink_rows_written_total", Help: "Rows really inserted, by table. Received minus written is what the idempotent write absorbed."}, []string{"table"})
	mBatchRows = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "sink_batch_rows", Help: "Records per flush.", Buckets: []float64{1, 10, 100, 500, 1000, 2000, 3000, 4000, 5000, 6000, 8000, 10000, 15000, 20000, 40000}})
	mFlush = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "sink_flush_duration_seconds", Help: "Database transaction of a flush, from BEGIN to the end of COMMIT, retries of a failed one excluded.",
		Buckets: prometheus.ExponentialBuckets(0.001, 2, 18)}) // 1 ms .. 131 s
	mFlushErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "sink_flush_errors_total", Help: "Database transactions that failed; the flush is retried until it works."})
	mCommitErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "sink_offset_commit_errors_total", Help: "Offset commits that failed; the batch is read again and absorbed by the idempotent write."})
	mBuffered = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "sink_buffered_records", Help: "Records held by the replica and not yet committed to Postgres."})
	mBad = promauto.NewCounter(prometheus.CounterOpts{
		Name: "sink_unreadable_total", Help: "Records that are not valid, skipped."})
)

func serveMetrics(addr string) {
	http.Handle("/metrics", promhttp.Handler())
	go func() { log.Fatal(http.ListenAndServe(addr, nil)) }()
}
