package main

import (
	"log"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	mBusy = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "investigator_inflight_calls", Help: "Calls to the risk service in flight."})
	mPending = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "investigator_pending_records", Help: "Records fetched and not finished (running, waiting or being handed off)."})
	mPaused = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "investigator_paused_partitions", Help: "Partitions whose fetching is paused (backpressure or a retry delay)."})
	mCalls = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "investigator_calls_total", Help: "Calls to the risk service by outcome: ok, 500, 429, timeout, error."}, []string{"outcome"})
	mLatency = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "investigator_call_duration_seconds", Help: "Duration of a call, whatever its outcome.",
		Buckets: prometheus.ExponentialBuckets(0.01, 2, 11)}) // 10 ms .. 10 s
	mRetries = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "investigator_retries_total", Help: "Records sent to a retry topic, by level."}, []string{"level"})
	mDLQ = promauto.NewCounter(prometheus.CounterOpts{
		Name: "investigator_dlq_total", Help: "Records sent to the dead-letter topic."})
	mResults = promauto.NewCounter(prometheus.CounterOpts{
		Name: "investigator_results_total", Help: "Results produced."})
	mBad = promauto.NewCounter(prometheus.CounterOpts{
		Name: "investigator_unreadable_total", Help: "Records that are not valid decisions, skipped."})
)

func serveMetrics(addr string) {
	http.Handle("/metrics", promhttp.Handler())
	go func() { log.Fatal(http.ListenAndServe(addr, nil)) }()
}
