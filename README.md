# fraud-stream

Streaming fraud detection in Go with Kafka. A learning and portfolio project about partitions, consumer groups, exactly-once, backpressure and high throughput. It runs locally with Docker; nothing is paid or deployed in the cloud.

There is no fixed volume target: the goal is to push the system until it breaks, measure the maximum throughput and find the bottleneck.

## Architecture

```
generator --> [transactions] --> rules engine --> [decisions] --> Postgres (batch writes)
 (rate +        keyed by         (consumer group,   (exactly-once,
  fraud          card ID          per-card state)    Kafka transactions)
  patterns)                            |
                                       +--> investigation queue --> slow workers
                                            (backpressure, retry with backoff, DLQ)

Prometheus + Grafana: throughput, lag per partition, p99 (kafka-exporter for lag)
```

- **Generator**: producer with an adjustable rate and injected fraud patterns, writing to topic `transactions` keyed by card ID.
- **Rules engine**: consumer group with per-card state, restored from a changelog topic (velocity, amount vs average, impossible travel); writes to topic `decisions` with exactly-once.
- **Investigation queue**: suspicious cases are processed asynchronously by slow workers.
- **Stress tests**: find the maximum, scale partitions and consumers, kill a consumer mid-run and prove nothing is lost or decided twice.

Stack: Go, [franz-go](https://github.com/twmb/franz-go), Kafka in KRaft mode (no Zookeeper), Postgres, Prometheus, Grafana.

## Running

Requires only Docker. Go is never installed on the host; every Go command runs in the `golang` image.

```
make up       # Kafka (1 broker, KRaft), Kafka UI http://localhost:8080, Prometheus :9090, Grafana http://localhost:3000
make topics   # list topics in the broker
make test     # go test
make generate RATE=5000 DURATION=30s   # publish transactions (needs `make up`)
make engine REPLICAS=3   # rules engine replicas (needs `make up`)
make lag      # consumer group lag per partition
make stress REPLICAS=1   # step the rate and find where lag stops being flat
make profile  # 30 s CPU profile of an engine replica, while a load runs
make detection   # decisions vs generator labels
make statecheck  # decisions vs a clean replay of the rules
make verify ARGS="-sent=5000000"   # duplicates and missing decisions (read_committed)
make killtest MODE=exactly-once    # SIGKILL replicas during a load, then verify (wipes the broker)
make down
```

### Generator

`make generate` runs `cmd/generator` in a Go container on the compose network. `RATE=0` (default) means as fast as possible; `ARGS` passes extra flags: `make generate RATE=0 DURATION=1m ARGS="-compression=zstd -linger=20ms"`. It creates the topic if missing, prints events/s every second and a summary at the end. Each flag also reads an env var `GEN_<NAME>` (`-fraud-ratio` is `GEN_FRAUD_RATIO`).

Events are JSON (`transaction_id` UUID v7, `card_id`, `amount_cents` integer, `currency`, `merchant_id`, `country`, `timestamp`) keyed by card ID. Injected fraud (velocity burst, amount spike, impossible travel) is labelled in the record header `x-injected-pattern`; legit events have no header.

| Flag | Default | Meaning |
|---|---|---|
| `-broker` | `localhost:9092` (`kafka:19092` in compose) | bootstrap address |
| `-topic`, `-partitions` | `transactions`, 12 | topic; partitions only when it is created |
| `-cards` | 1000000 | card pool size |
| `-rate` | 0 | events/s, 0 = max |
| `-duration`, `-count` | 0 | stop after; 0 = no limit (Ctrl-C also stops) |
| `-fraud-ratio` | 0.01 | fraction of events that belong to a fraud pattern |
| `-seed` | 0 | 0 = random, printed at start |
| `-linger`, `-batch-bytes` | 5ms, 1 MiB | producer batching |
| `-compression` | `lz4` | `none`, `lz4`, `snappy`, `zstd` |
| `-acks` | `all` | `all` (idempotent producer), `leader`, `none` |
| `-max-buffered` | 100000 | records buffered before `Produce` blocks |

### Rules engine

`make engine REPLICAS=3` starts `cmd/engine` replicas (compose profile `engine`, same as `docker compose --profile engine up -d --scale engine=3 engine`); `make engine-logs` follows them and `make engine-stop` stops them. They join consumer group `fraud-engine` on `transactions` (`ENGINE_GROUP=other make engine` uses another group, which re-reads from the start), keep per-card state in memory and publish one decision per transaction to `decisions` (created with the same partition count), keyed by card ID. Each flag also reads `ENGINE_<NAME>`.

Decision JSON: `transaction_id`, `card_id`, `decision` (`approved` or `suspicious`), `rules`, `instance`, `processed_at`. The generator's `x-injected-pattern` header is copied onto the decision as a label; the rules never read it.

**Velocity rule**: a card is suspicious when the new event is the Nth or later in `(t - window, t]` of event time (defaults 5 in 60 s). Out-of-order events are kept in order; a late event is judged only by the events before it in event time. Old events are evicted, and idle cards are swept every 10 s.

**Amount spike rule**: suspicious when the amount is above `-spike-factor` (10) times the card's running average, once the card has `-spike-min-history` (5) transactions. A flagged amount is not added to the average.

**Impossible travel rule**: suspicious when the previous transaction of the card was in another country and the distance between the two country centres divided by the time between them is above `-travel-max-speed` (900 km/h). Late events (older than the card's newest) are ignored by this rule. A decision lists every rule that fired in `rules`.

**State and changelog.** State is a map per partition, and the partition that owns a card owns its state. Per card: events inside the velocity window, running average amount and count, last country and time. In exactly-once mode every batch also writes the cards it changed (one record per card, final state, compact binary value) to the compacted topic `engine-state-changelog`, in the same Kafka transaction as the decisions and the offsets. The changelog has the same partition count as `transactions` and each record goes to the partition it was consumed from, so changelog partition N holds exactly the cards of transactions partition N. When a partition is assigned, the engine reads its changelog partition from the start to its end (`read_committed`) before any record of that partition is processed, and logs `restore: partition N: X cards from Y records in T`. The old owner still drops its copy on revoke; the new owner gets it back from the changelog. Restore time grows with the changelog partition size (it keeps several versions of a card until compaction runs).

**Aborts do not count twice.** The store remembers each card as it was before the open batch touched it. When the transaction commits the copies are dropped; when it aborts the cards are put back, so the batch that is read again is applied once. (`TestAbortReplayEqualsSingleRun`.) At-least-once mode keeps phase 2 behaviour: state in memory only, no changelog, no restore.

`make statecheck` replays the whole `transactions` topic through the rules with fresh state and compares with the published decisions: extra flags are false alarms, missed flags are lost detections. `make killtest` runs it too.

Two modes (`-mode`, `ENGINE_MODE`): `exactly-once` (default) runs every poll as a Kafka transaction (`GroupTransactSession`, transactional ID `fraud-engine-<instance>`): the decisions and the consumed offsets commit together, and a rebalance or produce error aborts and re-reads the batch. `at-least-once` commits the offsets after the decisions are acknowledged, so a crash can produce duplicates. Start replicas in a mode with `ENGINE_MODE=at-least-once make engine REPLICAS=3`. `cmd/detection` and `cmd/verify` read `decisions` with `read_committed`.

| Flag | Default | Meaning |
|---|---|---|
| `-broker` | `localhost:9092` (`kafka:19092` in compose) | bootstrap address |
| `-topic`, `-decisions-topic` | `transactions`, `decisions` | input and output |
| `-group` | `fraud-engine` | consumer group |
| `-instance` | hostname | name in every decision |
| `-velocity-threshold`, `-velocity-window` | 5, 60s | velocity rule |
| `-spike-factor`, `-spike-min-history` | 10, 5 | amount spike rule |
| `-travel-max-speed` | 900 | impossible travel rule, km/h |
| `-changelog-topic` | `engine-state-changelog` | compacted state topic (exactly-once) |
| `-partitions` | 12 | only if the engine has to create `transactions` |
| `-mode` | `exactly-once` | `exactly-once` or `at-least-once` |
| `-transactional-id` | `fraud-engine-<instance>` | stable per replica (exactly-once) |

`make detection` reads `decisions` and prints, per injected pattern, transactions flagged and missed, injected instances caught (one card and pattern) and the rules that fired, and the false positive rate on legit transactions. Use it on a fresh topic (`make down && make up`). Note that only the later transactions of a pattern can be flagged (the 5th onwards of a burst, the second of a travel pair), so the per-transaction rate has a ceiling below 100%. Results: [docs/results/phase-5.md](docs/results/phase-5.md).

### Kill test

`make killtest MODE=exactly-once` (or `at-least-once`; `COUNT=5000000 KILL_RATE=50000`) resets the stack, starts 3 replicas, sends COUNT transactions, `docker kill`s a replica twice during the load and restarts it, waits for lag 0 and runs `make verify`. It exits non-zero on duplicates or missing decisions: expect 0 and 0 in exactly-once and some duplicates in at-least-once. Results and the cost of transactions: [docs/results/phase-4.md](docs/results/phase-4.md).

### Metrics and stress test

`make up` also starts Prometheus (http://localhost:9090), kafka-exporter (consumer lag per partition) and Grafana (http://localhost:3000, anonymous viewer, no login). The dashboard `fraud-stream` is provisioned from `grafana/dashboards/fraud-stream.json` and is the home page: throughput in and out, lag per partition, p50/p99 latency, decisions by result, rebalances and dropped state, batch size. The generator (containers `generator-1..8`) and every engine replica serve `/metrics` on `:2112` (`-metrics-addr`); the engine also serves `/debug/pprof` there.

`make stress REPLICAS=1` starts the replicas, then steps the rate with 6 generator containers, 90 s per step, and prints one row per step: produced/consumed events/s, lag, lag growth and p99. It stops after the first rate where lag keeps growing. Options: `RATES="50000 100000 200000"`, `STEP=90`, `GENERATORS=6`. Start from a fresh topic (`make down && make up`) for every run. While a load is running, `make profile` prints a 30 s CPU profile of one engine replica. Results and the bottleneck analysis: [docs/results/phase-3.md](docs/results/phase-3.md).

## Phases

The detailed plan (in Portuguese) is in [docs/plano.md](docs/plano.md).

- [x] 0. Skeleton
- [x] 1. Transaction generator
- [x] 2. Rules engine v1
- [x] 3. Metrics and the first stress run
- [x] 4. Exactly-once and the kill-a-consumer test
- [x] 5. State with changelog topic, amount and impossible-travel rules
- [ ] 6. Investigation queue
- [ ] 7. Batch writes to Postgres
- [ ] 8. 3 brokers, replication, broker failure, final report
