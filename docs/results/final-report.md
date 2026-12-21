# fraud-stream: final report

A streaming fraud-detection pipeline on Kafka, built to measure how far it goes, where it breaks and what it still guarantees when parts die. Everything ran on one 12-core, 14 GB machine shared with other workloads; each number is one run, so treat differences of a few percent as noise. Each figure links to the page that has the run.

## Architecture

```
generator --> [transactions] --> rules engine --> [decisions] --+--> sink --> Postgres
 (rate +       keyed by card      (consumer group,   +changelog  |    (batches, COPY, ON CONFLICT)
  fraud                           per-card state,    one Kafka   +--> investigators --> riskapi
  patterns)                       Kafka txns)        txn            (backpressure, retry topics, DLQ)
                                                                          |
                                                          [investigation-results] --> sink
Kafka: 3 KRaft brokers, replication 3, min ISR 2.  Prometheus + Grafana on everything.
```

## Measured maximum of each stage

| Stage | Maximum | Bottleneck and why | Source |
|---|---:|---|---|
| Generator | at least 400k events/s with 6 containers (its own limit was not isolated) | one goroutine per container builds and marshals JSON; I scaled containers until the engine was the limit | [phase 3](phase-3.md) |
| Engine, 1 replica, velocity rule only | about 125k/s sustainable, ceiling 133k (at-least-once), 128k (exactly-once) | one goroutine: JSON decode about half the loop, JSON encode a fifth, GC scanning per-card `time.Time` slices second | [phase 3](phase-3.md), [phase 4](phase-4.md) |
| Engine, 3 replicas, same code | about 350k/s sustainable, ceiling about 390k (379k exactly-once) | the same loop times 3, sharing the 12 cores with Kafka and the generators (slightly under linear) | [phase 3](phase-3.md), [phase 4](phase-4.md) |
| Engine with changelog and 3 rules, 1 / 3 replicas | between 50k and 100k, ceiling about 92k / between 200k and 300k, ceiling about 292k | the same loop plus about twice the records produced (one changelog record per decision), more fields to decode, GC | [phase 5](phase-5.md) |
| Investigators | no ceiling measured on purpose: 37 calls/s in steady state equals the arrival rate; one replica can do about 80 calls/s | the external service (100 req/s capacity, 50 to 300 ms) and the client rate limit (80/s per replica), by design; 32 workers would do about 180/s at 0.18 s | [phase 6](phase-6.md) |
| Sink, COPY, 5,000 rows | about 26k rows/s per replica, about 45k with 2 | the Postgres backend of the writer at 75 to 85% of one core (tuple formation, two b-tree inserts, WAL); the sink itself uses 18 to 22% of a core and `discard` reaches 167k to 183k | [phase 7](phase-7.md) |
| Cluster, 3 brokers on one machine | full pipeline about 20k events/s, 1 broker slightly better; end-to-end p99 0.5 s (1 broker) against 4 s (3 brokers) | the sink and Postgres behind the engine, all on shared cores; replication costs latency (`acks=all` waits for two followers) and sink headroom, not engine throughput | [phase 8 (a)](phase-8.md) |

The pipeline end to end is limited by its slowest stage on this machine, the sink with Postgres (tens of thousands of rows per second), far below the engine (hundreds of thousands). Adding sink replicas raised it from 26k to 45k rows/s; the machine's cores run out before the stages do.

## Guarantees and how each was proven

| Guarantee | Proof |
|---|---|
| **Exactly-once decisions** (no duplicate, none missing) | SIGKILL of two engine replicas during 5,000,000 transactions: 5,000,000 decisions, 0 duplicates, 0 missing; the same test in at-least-once mode gives 84 duplicates ([phase 4](phase-4.md), [exactly-once](killtest-exactly-once.txt), [at-least-once](killtest-at-least-once.txt)) |
| **State restored from the changelog** | A rebalance from 1 to 3 replicas dropped 623,422 cards and restored 623,422; a replay of the whole topic against the published decisions finds 0 false alarms and 5 missed flags after the same kill test (phase 4 code: 78,470 and 221,984) ([phase 5](phase-5.md)) |
| **Every suspicious decision investigated** exactly one way | Four scenarios (steady, 10x slower service, 30% errors, replicas killed): result or DLQ, never both, never neither (`missing=0 both=0 unknown=0`), DLQ 148 of 6,480 with 30% errors; memory flat while lag grew to 33,685 ([phase 6](phase-6.md)) |
| **Idempotent rows** in Postgres | Rows equal the distinct decisions in Kafka after sink kills, a 60 s table lock and a re-read of 1,000,000 duplicates (0 rows added) ([phase 7](phase-7.md)) |
| **Broker failure loses nothing** | One broker killed under 20k tx/s: an 8 s pause, 3,000,021 sent = 3,000,021 decisions = 3,000,021 rows, 0 duplicates. Two brokers killed: 0 records acknowledged for 67 s and 0 errors (the producer waited), then everything resumed: 3,600,015 = 3,600,015 = 3,600,015 ([phase 8](phase-8.md)) |

## Known limits and open items

- **JSON on the hot loop** ([phase 3](phase-3.md)): decoding and encoding are most of the engine's single-core loop. The fixes proposed there (a scanning decoder, `int64` times in the state) were only half done (the times, in phase 5); the decoder was not.
- **Phase 5 throughput drop, cause not isolated** ([phase 5](phase-5.md)): the ceiling fell 23% to 28% after the changelog and the new rules. The about-twice records produced and the GC cost are likely, but I did not measure the split.
- **637 duplicate result records** ([phase 6](phase-6.md)): after killing investigators, 637 results were written twice (same key and score); the cause is open. The compacted topic collapses them and the idempotent sink absorbs them, so nothing downstream is wrong.
- **Group stalls on SIGKILL**: a killed member holds its partitions for the 45 s session timeout, in every kill test (phases 4, 6, 7 and again after the broker kill in phase 8).
- **Cluster on one machine**: it shows the cost and the failure behaviour of replication, not scale-out; the 3-broker p99 of 4 s and the earlier sink slowdown are not explained ([phase 8](phase-8.md)).
- **Observability gaps**: the exporter exposes no active controller or ISR-shrink metric, and it reports healthy values while the metadata quorum is gone.
- **Two bugs the cluster exposed**, both fixed: the state restore ignored the broker list, and topic creation raced with metadata ([phase 8](phase-8.md)).
- **Not tested**: investigators with a broker failure, longer or repeated broker failures, disk failure (the data lives in container storage), network partitions, more than one run per case, state eviction (cards are never evicted from state or the changelog).

## What I would do next

1. Move JSON off the engine's hot loop and run partitions in parallel inside a replica; remeasure phases 3 and 5 to settle the phase 5 drop.
2. Put the brokers on separate machines (or cgroups) to measure replication and failure without CPU sharing, and find why p99 is 8x higher with 3 brokers.
3. Shorten failure detection (static membership, a smaller session timeout) and measure the stall again.
4. Trace the 637 duplicate results to the instance that wrote them.
5. Add a JMX exporter for the controller and ISR metrics, and run every kill test several times for a spread instead of a single figure.
