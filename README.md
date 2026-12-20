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
make up       # Kafka (1 broker, KRaft), Postgres :5433, Kafka UI http://localhost:8080, Prometheus :9090, Grafana http://localhost:3000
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
make investigator INVESTIGATORS=2   # risk service + investigator replicas (needs `make up`)
make risk-set SET="latency=500ms&jitter=2s&error-rate=0.2"   # change the risk service while it runs
make investcheck   # every suspicious decision has one result or one DLQ entry
make sink SINKS=2 STRATEGY=copy   # Postgres sink replicas (needs `make up`); `make psql`, `make sinkcheck`
make sinkbench   # phase 7: strategies x batch sizes against a backlog
make sinkrun SINK_SCENARIO=slowdb   # phase 7 runs: steady, slowdb, kill (wipes the broker and Postgres)
make investigate SCENARIO=degrade   # phase 6 runs: steady, degrade, failures, kill (wipes the broker)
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

### Investigation queue

Every suspicious decision is investigated by calling an external risk service that is slow, limited and unreliable. The engine never waits for it: the investigator is another consumer group (`fraud-investigator`) on the `decisions` topic.

```
decisions --> investigator (group fraud-investigator, N replicas) --calls--> riskapi
                 |  ok       --> investigation-results   (compacted, key = transaction ID)
                 |  failed   --> investigations-retry-1 --> -retry-2 --> -retry-3   (not-before time in a header)
                 |  failed after the last attempt --> investigations-dlq   (headers: x-error, x-attempt, x-source)
```

**Why `decisions` and not a topic fed by the engine.** The engine is the part that must stay fast and was verified in phases 4 and 5; reading `decisions` with its own group leaves it untouched (no extra produce in its transaction), and the investigator can be started late, replayed or scaled without the engine knowing. The cost is that it reads every decision, about 97% of them approved, and skips them after a JSON decode; the skipped records still count for the offset.

**Risk service** (`cmd/riskapi`, own container, port 8081). `POST /score` waits `latency` plus a random part up to `jitter` (default 50 ms + up to 250 ms), then answers 200 with a score (a hash of the transaction ID, so a repeated call gives the same answer), or 500 with probability `error-rate`. With probability `timeout-rate` it hangs for `hang` (10 s, longer than the client timeout). Above `capacity` requests in one second it answers 429. All of them are flags / `RISKAPI_<NAME>` variables and can be changed while it runs: `make risk-set SET="latency=500ms&jitter=2s&error-rate=0.2&timeout-rate=0.1&capacity=50"` (`GET localhost:8081/admin` shows them).

**Investigator** (`cmd/investigator`, compose profile `investigator`, `make investigator INVESTIGATORS=2`). Flags also read `INVESTIGATOR_<NAME>`.

| Flag | Default | Meaning |
|---|---|---|
| `-inflight` | 32 | calls in flight at once, per replica (the number of workers) |
| `-max-pending` | 4 x inflight | fetching pauses when this many records are unfinished; resumes at half |
| `-rate-limit` | 80 | calls/s per replica, a token bucket; keep it below the service capacity |
| `-timeout` | 3s | HTTP timeout of one call |
| `-retry-delays` | `2s,8s,30s` | one retry topic per entry (`investigations-retry-1..3`) and one more attempt, so 4 attempts in all |
| `-risk-url`, `-group`, `-topic`, `-partitions` | | service, consumer group, input topic, partitions of the topics it creates (12) |

- **Concurrency and offsets.** A poll loop reads records and hands the suspicious ones to `-inflight` workers; calls finish in any order. A partition's offset is committed only up to its oldest unfinished record (`internal/investigate/tracker.go`, explained in its comment): a record counts as finished when its result, retry or DLQ record was acknowledged by the broker. A crash can repeat work, never skip it. Commits are marks (`AutoCommitMarks`) flushed every second and on rebalance.
- **Backpressure.** When unfinished records reach `-max-pending` the replica pauses the fetching of all its partitions (`PauseFetchPartitions`) and resumes at half. Memory is bounded by `max-pending` plus one poll of 200 records, however large the lag grows; the lag stays in Kafka.
- **Client side.** The token bucket starts at `-rate-limit`; a 429 halves its rate (down to 1/20) and each success adds 1% of the limit back. A 429 also counts as a failed attempt. 500, timeout, 429 and unreadable answers are all retried the same way.
- **Retry and DLQ.** A failed record is produced to the retry topic of its level with headers `x-attempt` and `x-not-before` (unix ms) and its offset is then finished, so nothing waits inside the main flow. The delay is `delay[level]` with equal jitter, between half and all of it. The same consumer reads the retry topics; a record that is not due yet is not processed: the replica rewinds to it (`SetOffsets`) and pauses that one partition until it is due. After the last attempt the record goes to `investigations-dlq` with `x-error`, `x-attempt` and `x-source` (topic/partition/offset). Those pauses count in the paused-partitions metric: with 12 partitions and 3 retry topics there are 48 partitions in all.
- **Results and idempotence.** `investigation-results` is keyed by transaction ID and has `cleanup.policy=compact`; the value has `score`, `verdict`, `attempts`, `latency_ms`. The write is **idempotent, not transactional**: the result is produced and acknowledged before the offset can move, so a crash loses nothing, but a record that was produced and not yet committed is investigated again by another replica and produces a second record with the same key and the same score. Compaction collapses them; until then a reader sees both. A transactional write could not avoid this: completions are out of order, so a transaction cannot commit an offset that covers an unfinished earlier record, and the finished one would be redone after a crash all the same. `make investcheck` counts those copies (`extra_result_records`).
- **Lag floor.** The engine writes `decisions` in Kafka transactions and each one leaves a commit marker that a consumer never sees, so the investigator group's lag never goes below about 1 per partition (12). The kafka-exporter lag also trails the real position by the commit interval (1 s) and its scrape, about 300 to 700 records at 1,000 decisions/s.

`make investcheck` (`cmd/investcheck`) reads `decisions`, `investigation-results` and `investigations-dlq` and checks that every suspicious transaction has a result or a DLQ entry, not both and not neither, and that no outcome exists for a transaction that is not suspicious. It exits 1 on a violation (`ARGS=-strict` also fails on extra copies).

Run the four phase 6 scenarios with `make investigate SCENARIO=steady|degrade|failures|kill` (each resets the stack; `scripts/investigate-all.sh` runs them all in a row). Knobs: `RATE` (1000 tx/s), `DURATION` (180 s), `FRAUD` (0.05), `INVESTIGATORS`. They write a sample every 5 s to `docs/results/phase-6-<scenario>.tsv`. `degrade` raises the service latency to 500 ms + up to 2 s at 60 s and restores it at 125 s; `failures` runs with 30% 500s and 10% timeouts; `kill` runs 2 replicas with 5% errors and `docker kill`s each once. In Grafana (http://localhost:3000) the bottom panels show in-flight calls, pending records, paused partitions, calls by outcome, p50/p99, retries by level, the DLQ, the investigator lag and the engine throughput next to it. Results: [docs/results/phase-6.md](docs/results/phase-6.md).

### Postgres sink

`cmd/sink` is another consumer group (`fraud-sink`, read_committed) that reads `decisions` and `investigation-results` and writes them to Postgres in batches. Postgres 17 runs in the compose stack (`make up`); the schema is `migrations/001_init.sql`, applied when the container starts with an empty data directory. Results of the runs are in [docs/results/phase-7.md](docs/results/phase-7.md).

```
decisions ------------+
                      +--> sink (group fraud-sink, N replicas) --one transaction per batch--> Postgres
investigation-results +        |                                   decisions, investigations
                               +-- after COMMIT: commit the Kafka offsets
```

**Schema: two tables, not one.** `decisions` (transaction ID as `uuid` primary key, card ID, decision, rules, processed-at) and `investigations` (transaction ID primary key, card ID, score, verdict, attempts, latency, investigated-at). The alternative was nullable investigation columns on `decisions`, filled by an update. Two tables win here because each topic is a plain insert-only stream (an update rewrites the whole row, leaves a dead tuple and writes more WAL), the two topics are read independently so a result can arrive before its decision (no ordering dependency, and no foreign key for the same reason), and `decisions` stays narrow. The price is a join (`USING (transaction_id)`) to see a decision with its outcome.

**Indexes: the primary key plus `decisions (card_id, processed_at DESC)`**, for "what did this card do lately". Every extra index is paid on every insert: one more b-tree insert, more WAL and more cache. The card index is the expensive kind because cards are random, so each row lands on a different leaf page (the UUID v7 primary key is time ordered and always appends). Measured in phase 7: dropping it made the load 19% (COPY) to 43% (multi-row) faster. Add an index only when a query needs it; a partial index on `decision = 'suspicious'` would be cheap (about 1% of the rows) if suspicious decisions are what gets queried.

**Batching.** Records are collected until `-batch-size` records or until the oldest one is `-batch-interval` old, whichever comes first (`internal/sink/batch.go`), then written in one database transaction. Size sets the throughput (fewer round trips, commits and WAL flushes per row); the interval caps the latency when traffic is low: a row waits at most the interval plus the write, so at 200 ms a quiet topic still shows up in Postgres within about 0.2 s. The cost of a big batch is more rows to repeat after a crash (harmless, see below) and a longer transaction.

**Strategies** (`-strategy`, `make sink STRATEGY=multi`), all inside the batch's one transaction:

| Strategy | What it does |
|---|---|
| `row` | one `INSERT ... ON CONFLICT DO NOTHING` per row, one round trip each. The baseline. |
| `multi` | multi-row `INSERT ... VALUES (...),(...) ON CONFLICT DO NOTHING`, as many rows per statement as the 65,535 bind parameters allow. |
| `copy` (default) | `COPY` into a temporary staging table, then `INSERT ... SELECT ... ON CONFLICT DO NOTHING`. `COPY` alone cannot do `ON CONFLICT`: one repeated key aborts the entire load, so the staging table (no unique index, takes anything) is the buffer that lets Postgres skip the duplicates. |
| `discard` | writes nothing, only commits offsets: the ceiling of everything before the database. Benchmarks only. |

**Idempotent, and effectively-once.** The primary key is the transaction ID and every write is `ON CONFLICT (transaction_id) DO NOTHING`, so a record read twice inserts nothing the second time, whatever the strategy, even with the same ID twice inside one batch. The first row wins; a repeated decision is identical and a repeated result differs only in `attempts`, `latency_ms` and `investigated_at` (the score is a function of the transaction ID). Offsets are committed only after the database commit, so the only failure is a repeat, never a loss; the long version is the comment at the top of `cmd/sink/main.go`. `make test-db` runs the idempotence test against the compose Postgres for every strategy.

**Backpressure.** The flush runs inside the poll loop. When Postgres is slow (a lock, a CPU limit, a heavy query) the loop sits in the flush, nothing is polled, the client stops fetching, and the backlog stays in Kafka as lag. Memory is bounded by one batch (at most `-batch-size` plus one poll of the same size) and one buffered fetch, however long it lasts. A failed flush is retried with a growing pause (up to 5 s) until it works. While it waits the replica is not polling, so the group can drop it if it exceeds the rebalance timeout (60 s by default); the next owner then repeats from the last committed offsets.

| Flag | Default | Meaning |
|---|---|---|
| `-strategy` | `copy` | `row`, `multi`, `copy` (or `discard`) |
| `-batch-size` | 5000 | records that trigger a flush |
| `-batch-interval` | 200ms | age of the oldest record that triggers a flush |
| `-dsn` | `postgres://fraud:fraud@localhost:5433/fraud` | Postgres connection (`postgres:5432` in compose) |
| `-group`, `-decisions-topic`, `-results-topic`, `-broker` | `fraud-sink`, ... | as in the other programs |
| `-exit-when-idle` | 0 | exit after this long without records and print a summary; for benchmarks |

Flags also read `SINK_<NAME>`. `make sink SINKS=2 STRATEGY=multi` starts replicas (scale them up to the 12 partitions); `make sink-logs`, `make sink-stop`.

**Querying the data.** `make psql` opens a shell; for example:

```
make psql ARGS='-c "SELECT decision, count(*) FROM decisions GROUP BY 1"'
make psql ARGS='-c "SELECT * FROM decisions WHERE card_id = '"'"'card-42'"'"' ORDER BY processed_at DESC LIMIT 10"'
make psql ARGS='-c "SELECT d.card_id, d.rules, i.verdict, i.score FROM decisions d JOIN investigations i USING (transaction_id) LIMIT 10"'
```

`make sinkcheck` (after a run, with the sink lag at 0) runs `scripts/sinkcheck.sql` and compares it with Kafka: rows in `decisions` equal the distinct decision IDs in the topic, rows in `investigations` equal the suspicious transactions that got a result, no transaction ID twice, no investigation without a suspicious decision. Exit status 1 on a difference. The runs are `make sinkbench` (strategies and batch sizes against a backlog) and `make sinkrun SINK_SCENARIO=steady|slowdb|kill`; each wipes the stack and writes to `docs/results/phase-7-*.tsv`.

The dashboard has six more panels: rows written per second by table (and duplicates absorbed), sink lag by topic, flush duration p50 and p99, batch size, flush errors with records buffered, and sink memory.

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
- [x] 6. Investigation queue
- [x] 7. Batch writes to Postgres
- [ ] 8. 3 brokers, replication, broker failure, final report
