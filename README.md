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
make down
```

## Phases

The detailed plan (in Portuguese) is in [docs/plano.md](docs/plano.md).

- [ ] 0. Skeleton
- [ ] 1. Transaction generator
- [ ] 2. Rules engine v1
- [ ] 3. Metrics and the first stress run
- [ ] 4. Exactly-once and the kill-a-consumer test
- [ ] 5. State with changelog topic, amount and impossible-travel rules
- [ ] 6. Investigation queue
- [ ] 7. Batch writes to Postgres
- [ ] 8. 3 brokers, replication, broker failure, final report
