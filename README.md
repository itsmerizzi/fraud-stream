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

Prometheus + Grafana: throughput, lag per partition, p99
```

- **Generator**: producer with an adjustable rate and injected fraud patterns, writing to topic `transactions` keyed by card ID.
- **Rules engine**: consumer group with per-card state (velocity, amount vs average, impossible travel); writes to topic `decisions` with exactly-once.
- **Investigation queue**: suspicious cases are processed asynchronously by slow workers.
- **Stress tests**: find the maximum, scale partitions and consumers, kill a consumer mid-run and prove nothing is lost or decided twice.

Stack: Go, [franz-go](https://github.com/twmb/franz-go), Kafka in KRaft mode (no Zookeeper), Postgres, Prometheus, Grafana.

## Running

Requires only Docker. Go is never installed on the host; every Go command runs in the `golang` image.

```
make up       # Kafka (1 broker, KRaft) + Kafka UI at http://localhost:8080
make topics   # list topics in the broker
make test     # go test
make generate RATE=5000 DURATION=30s   # publish transactions (needs `make up`)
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

## Phases

The detailed plan (in Portuguese) is in [docs/plano.md](docs/plano.md).

- [ ] 0. Skeleton
- [x] 1. Transaction generator
- [ ] 2. Rules engine v1
- [ ] 3. Metrics and the first stress run
- [ ] 4. Exactly-once and the kill-a-consumer test
- [ ] 5. State with changelog topic, amount and impossible-travel rules
- [ ] 6. Investigation queue
- [ ] 7. Batch writes to Postgres
- [ ] 8. 3 brokers, replication, broker failure, final report
