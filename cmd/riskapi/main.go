// Command riskapi simulates the external risk scoring service the investigator calls:
// slow, with a capacity limit and unreliable.
//
//	POST /score   {"transaction_id": "...", "card_id": "..."}  -> {"transaction_id", "score", "verdict"}
//	GET  /admin   current settings
//	POST /admin?latency=500ms&jitter=2s&error-rate=0.2&timeout-rate=0.1&capacity=50&hang=10s
//	              changes the given settings at runtime (the others stay as they are)
//
// Every setting is also a flag, and an environment variable RISKAPI_<NAME>. The score
// depends only on the transaction ID, so a repeated call gives the same answer.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"hash/fnv"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// settings can change while requests are running.
type settings struct {
	Latency     time.Duration `json:"latency"`      // base latency
	Jitter      time.Duration `json:"jitter"`       // plus a random part up to this
	ErrorRate   float64       `json:"error_rate"`   // fraction answered 500 after the latency
	TimeoutRate float64       `json:"timeout_rate"` // fraction that hang for Hang
	Hang        time.Duration `json:"hang"`
	Capacity    int           `json:"capacity"` // requests per second; above it: 429. 0 = unlimited
}

type server struct {
	mu     sync.Mutex
	s      settings
	window int64 // unix second of the current capacity window
	count  int
}

func (v *server) get() settings {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.s
}

// admit counts the request in the current one-second window.
func (v *server) admit() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	if now := time.Now().Unix(); now != v.window {
		v.window, v.count = now, 0
	}
	v.count++
	return v.s.Capacity == 0 || v.count <= v.s.Capacity
}

var (
	mReq = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "riskapi_requests_total", Help: "Requests by outcome: ok, 500, 429, hung."}, []string{"outcome"})
	mBusy = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "riskapi_in_flight", Help: "Requests being served."})
)

func main() {
	var (
		addr = flag.String("addr", ":8081", "address of the API, /admin and /metrics")
		s    settings
	)
	flag.DurationVar(&s.Latency, "latency", 50*time.Millisecond, "base latency")
	flag.DurationVar(&s.Jitter, "jitter", 250*time.Millisecond, "random extra latency, up to this")
	flag.Float64Var(&s.ErrorRate, "error-rate", 0, "fraction of requests answered 500")
	flag.Float64Var(&s.TimeoutRate, "timeout-rate", 0, "fraction of requests that hang for -hang")
	flag.DurationVar(&s.Hang, "hang", 10*time.Second, "how long a hung request waits (longer than the client timeout)")
	flag.IntVar(&s.Capacity, "capacity", 100, "requests per second above which the answer is 429 (0 = unlimited)")
	flag.VisitAll(func(f *flag.Flag) {
		name := "RISKAPI_" + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))
		if v, ok := os.LookupEnv(name); ok {
			if err := f.Value.Set(v); err != nil {
				log.Fatalf("%s: %v", name, err)
			}
		}
	})
	flag.Parse()

	srv := &server{s: s}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /score", srv.score)
	mux.HandleFunc("/admin", srv.admin)
	mux.Handle("/metrics", promhttp.Handler())
	log.Printf("riskapi on %s: %+v", *addr, s)
	log.Fatal(http.ListenAndServe(*addr, mux))
}

func (v *server) score(w http.ResponseWriter, r *http.Request) {
	mBusy.Inc()
	defer mBusy.Dec()
	cfg := v.get()
	if !v.admit() {
		mReq.WithLabelValues("429").Inc()
		w.Header().Set("Retry-After", "1")
		http.Error(w, "over capacity", http.StatusTooManyRequests)
		return
	}
	var in struct {
		ID string `json:"transaction_id"`
	}
	if json.NewDecoder(r.Body).Decode(&in) != nil || in.ID == "" {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if rand.Float64() < cfg.TimeoutRate {
		mReq.WithLabelValues("hung").Inc()
		sleep(r.Context(), cfg.Hang) // the client is gone by the time this ends
		http.Error(w, "too late", http.StatusGatewayTimeout)
		return
	}
	sleep(r.Context(), cfg.Latency+time.Duration(rand.Float64()*float64(cfg.Jitter)))
	if rand.Float64() < cfg.ErrorRate {
		mReq.WithLabelValues("500").Inc()
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	mReq.WithLabelValues("ok").Inc()
	h := fnv.New32a()
	h.Write([]byte(in.ID))
	score := float64(h.Sum32()%1000) / 1000
	verdict := "clear"
	switch {
	case score >= 0.8:
		verdict = "block"
	case score >= 0.5:
		verdict = "review"
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"transaction_id": in.ID, "score": score, "verdict": verdict})
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}

func (v *server) admin(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		q := r.URL.Query()
		v.mu.Lock()
		var err error
		for key, set := range map[string]func(string) error{
			"latency":      func(x string) (e error) { v.s.Latency, e = time.ParseDuration(x); return },
			"jitter":       func(x string) (e error) { v.s.Jitter, e = time.ParseDuration(x); return },
			"hang":         func(x string) (e error) { v.s.Hang, e = time.ParseDuration(x); return },
			"error-rate":   func(x string) (e error) { v.s.ErrorRate, e = strconv.ParseFloat(x, 64); return },
			"timeout-rate": func(x string) (e error) { v.s.TimeoutRate, e = strconv.ParseFloat(x, 64); return },
			"capacity":     func(x string) (e error) { v.s.Capacity, e = strconv.Atoi(x); return },
		} {
			if x := q.Get(key); x != "" {
				if err = set(x); err != nil {
					err = fmt.Errorf("%s: %w", key, err)
					break
				}
			}
		}
		cfg := v.s
		v.mu.Unlock()
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		log.Printf("admin: settings now %+v", cfg)
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v.get())
}
