# Phase 3: first stress test

How fast can the rules engine go with the phase 2 code, and what limits it?

## Setup

- One machine: 12 cores, 14 GB RAM, shared with other containers. Kafka (1 broker, topic `transactions` with 12 partitions, `decisions` with 12), the engine replicas, the generators, Prometheus and Grafana all run on it, so the numbers are a floor for the engine, not a clean lab figure.
- Generator: 6 containers in parallel, each at `rate/6`, so the generator is never the limit. Fraud ratio 1%, 1M cards, lz4, `acks=all`.
- Engine: phase 2 code, one `go run` container per replica, no CPU limit.
- Each run starts on a fresh stack (`make down && make up`). Each step runs 90 s and is measured in its last 30 s; the ramp stops after the first rate that cannot be sustained (`scripts/stress.sh`, `make stress`).
- A rate is **sustainable** when consumer lag grows by less than 2% of the produced rate. p99 is end-to-end latency: from the Kafka record timestamp (set by the generator) to the broker acknowledging the decision.

Raw output: [stress-1-replica.tsv](stress-1-replica.tsv), [stress-3-replicas.tsv](stress-3-replicas.tsv), [profile-1-replica.txt](profile-1-replica.txt).

## Results

### 1 replica

| target/s | produced/s | consumed/s | lag (end) | lag growth/s | p99 | verdict |
|---:|---:|---:|---:|---:|---:|---|
| 50,000 | 49,998 | 50,001 | 1,350 | +45 | 0.10 s | flat |
| 100,000 | 100,000 | 100,156 | 5,542 | +185 | 0.20 s | flat |
| 125,000 | 124,991 | 125,305 | 7,938 | +265 | 0.26 s | flat |
| 150,000 | 150,016 | 132,741 | 1,349,813 | +44,994 | 14.6 s | **growing** |

Maximum sustainable: **about 125k events/s** (the ceiling is about 133k/s: at 150k the engine consumed 132.7k/s and lag grew by 45k/s).

### 3 replicas

| target/s | produced/s | consumed/s | lag (end) | lag growth/s | p99 | verdict |
|---:|---:|---:|---:|---:|---:|---|
| 100,000 | 100,000 | 100,007 | 400 | +13 | 0.03 s | flat |
| 200,000 | 199,981 | 199,898 | 2,316 | +77 | 0.07 s | flat |
| 300,000 | 299,963 | 300,070 | 20,858 | +695 | 0.09 s | flat |
| 350,000 | 350,006 | 353,318 | 17,273 | +576 | 1.02 s | flat (p99 already climbing) |
| 400,000 | 399,958 | 388,030 | 1,699,595 | +56,653 | 8.0 s | **growing** |

Maximum sustainable: **about 350k events/s**, 2.8x the single replica; the ceiling is about 390k/s, close to 3 x 133k. Three replicas own 4 partitions each. The rest of the machine (generators, Kafka at 70-240% of a core, Prometheus) competes for the same 12 cores, which is why the scaling is slightly below linear.

## CPU profile of one replica at its limit

30 s profile (`make profile`) of the single replica while 200k/s was being produced, so it was saturated. Total samples 53.8 s in 30.2 s, i.e. 1.8 cores: one core is the poll loop, the other 0.8 is GC plus the producer goroutines. Full output in [profile-1-replica.txt](profile-1-replica.txt).

| cumulative | share of CPU | what |
|---:|---:|---|
| 28.7 s | 53% | the record loop in `main` (95% of one core's wall time) |
| 14.6 s | 27% | `json.Unmarshal` of the transaction (inside the loop) |
| 14.2 s | 26% | GC mark workers (`scanobject`, `findObject`) |
| 5.7 s | 11% | `json.Marshal` of the decision (inside the loop) |
| 4.7 s | 9% | franz-go building produce requests (background goroutine) |
| 3.4 s | 6% | lz4 compression of produce batches (background goroutine) |

Top flat: `runtime.scanobject` 3.7 s, `runtime.findObject` 3.5 s, `encoding/json.checkValid` 2.7 s (the validation pre-pass of `Unmarshal`), `lz4 CompressBlock` 1.6 s.

## Bottleneck

The engine is limited by **one goroutine**: the loop that decodes, applies the rule and encodes, which uses 95% of a core at 133k/s. Inside it, JSON decoding is about half of the time and JSON encoding about a fifth; state lookups and the `Produce` call are the remaining 30%. GC is the second cost: every card keeps a `[]time.Time`, whose `*Location` pointers make the GC scan about a million small slices.

The phase 2 guess ("JSON encode/decode plus produce") is half right: JSON is confirmed and decoding is clearly the larger part. Producing is **not** the limit: the client does compression and request building on its own goroutines, and the loop only pays for the `Produce` call. Kafka (one broker) was at 70-240% of a core and not the limit either. The limit per replica is therefore single-core CPU in the poll loop, and replicas scale it nearly linearly until the host runs out of cores.

## Suggested fixes (not done in this phase)

1. **Take JSON off the hot loop.** Decode only the three fields the rule needs with a streaming/scanning parser (no reflection, no `checkValid` pre-pass) and build the decision with `append`-style encoding into a reused buffer. This targets about 70% of the loop.
2. **Cut GC cost of the state.** Keep per-card timestamps as `int64` unix nanoseconds in a pointer-free slice so the GC has nothing to scan, and set `GOMEMLIMIT`/`GOGC` for the replica. Optionally process partitions in parallel goroutines (state is already per partition) to use more than one core per replica.

## Notes and caveats

- With 1M cards the share of `suspicious` decisions grows with the rate (about 45% at 100k/s), because each card receives more than 5 events per minute. It does not change the cost per event much, but it is not a realistic fraud ratio; raise `-cards` for a realistic mix (state memory grows with it).
- The very first attempt on this machine was discarded: under a host load average above 100 (other containers) the single replica lost its group session (`UNKNOWN_MEMBER_ID`), rejoined and dropped its state. The cause was not investigated; the rerun above had a quiet host. Treat the figures as one run each, not averages.
- The generator timestamps fraud-pattern events in the past, so latency uses the Kafka record timestamp, not the JSON `timestamp` field.
