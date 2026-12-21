# Phase 8: 3 brokers, replication and broker failure

The Kafka cluster is now 3 KRaft nodes (`docker-compose.cluster.yml`, `make cluster`): combined broker and controller nodes, replication factor 3 and `min.insync.replicas=2` for every topic (the broker defaults, so every topic the programs create has them), the same for the offsets and transaction-state topics, producers `acks=all` and idempotent. `make topics-describe` confirms `ReplicationFactor: 3` and `min.insync.replicas=2` on `transactions`, `decisions`, `engine-state-changelog`, `__consumer_offsets` and `__transaction_state`. The single-broker setup stays as the default (`make up`). Design and commands are in the README.

Same machine as before (12 cores, 14 GB, shared with other workloads), **all three brokers on it**: these runs measure the cost of replication and the behaviour on failure, not scale-out (three brokers on one machine share the same CPU, disk and memory). One run each, so small differences are noise. Raw files: `phase-8-throughput-*-broker.tsv`, `phase-8-kill1.{tsv,txt}`, `phase-8-kill2.{tsv,txt}` and the generator's per-second logs `phase-8-kill*-generator.log`. All runs are `make clusterrun SCENARIO=... CLUSTER=...` (`scripts/cluster.sh`) and start from a wiped stack.

## (a) Full pipeline, 1 broker against 3 ([1 broker](phase-8-throughput-1-broker.tsv), [3 brokers](phase-8-throughput-3-broker.tsv))

Same settings in both: 3 engine replicas (exactly-once), 1 investigator, 4 sink replicas (COPY, 5,000 rows), 4 generators; each step 90 s, measured in the last 30 s with the lag averaged over 15 s. A step is "flat" when neither the engine lag nor the sink lag grows by more than 2% of the produced rate. The ramp stops at the first growing step after the first one (the first step also warms up).

| brokers | target/s | produced/s | engine decisions/s | sink rows/s | engine lag growth/s | sink lag growth/s | engine p99 | verdict |
|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 1 | 20,000 | 18,464 | 19,593 | 19,844 | -18 | -271 | 0.49 s | flat |
| 1 | 30,000 | 27,693 | 28,611 | 24,786 | -37 | +4,085 | 0.50 s | **growing** (sink) |
| 3 | 20,000 | 17,868 | 20,460 | 19,325 | -488 | +1,462 | 4.03 s | borderline (sink lag +1,462/s against a limit of 357) |
| 3 | 30,000 | 26,695 | 29,255 | 13,508 | -269 | +17,458 | 4.05 s | **growing** (sink) |

- **The engine kept the same throughput** (19.6k against 20.5k decisions/s at 20k, 28.6k against 29.3k at 30k). What replication cost is elsewhere.
- **End-to-end p99 went from 0.5 s to 4.0 s**, at both rates. The decision counts as done when its Kafka transaction commits, and with `acks=all` and replication 3 every produce, offset commit and transaction marker waits for two followers.
- **The sink fell behind earlier with 3 brokers**: 13.5k rows/s against 24.8k at the 30k step, and slightly behind already at 20k. I did not isolate why. My guess is CPU: replication adds fetch work in every broker, the brokers, 3 engines, 4 sinks, 4 generators and Postgres all share 12 cores, and the sink loop waits on fetches that are slower; I did not profile it.
- **Where the full pipeline tops out on this machine**: about 20k events/s sustained with 1 broker (the sink, Postgres and the shared cores; the engine alone does 90k to 125k per replica, phases 3 to 5) and a bit below that with 3. The ramp has coarse steps (20k, 30k) because each took more than 5 minutes; the real maximum lies between them for 1 broker and at or just under 20k for 3.
- Produced is 5% to 11% under the target in every step; the generators are `go run` containers sharing the same cores and the rate is read from Prometheus over 30 s. I did not investigate.

## (b) One broker killed under load ([tsv](phase-8-kill1.tsv), [txt](phase-8-kill1.txt), [generator log](phase-8-kill1-generator.log))

20,000 tx/s for 150 s (3,000,021 transactions), 3 engines, 2 sinks. `docker kill` (SIGKILL) of `kafka-2` (a broker and a controller voter; 46 partitions were still led by it 6.7 s after the kill) at 40 s, started again 52 s later.

| | |
|---|---|
| leader election | the topic metadata showed no partition led by the dead broker between 6.7 s and 13.3 s after the kill (the poll runs `kafka-topics.sh`, a JVM start each time, so the resolution is about 6 s); the broker session timeout is 9 s |
| producer stall (generator log, per second) | acknowledgements stopped for 8 s (13:32:51 to 13:32:58), 7,513 events in the last partial second; 115,250 events in the first second after (buffer flushed), full rate again 14 s after the kill; 0 produce errors |
| engine | decisions fell to 0 around the stall and caught up at 38k decisions/s in the next sample (lag back to 1,200 within 10 s); one aborted transaction (a batch of 2,983 records decided again) |
| under-replicated partitions | 136 from the first scrape after the kill until the broker had been back for 26 to 31 s (the last non-zero sample is 120 s, 0 at 125 s; the broker returned at about 94 s) |
| partitions below the min ISR (2) | 0 throughout: with 2 of 3 replicas in sync, writes were never refused |
| brokers reported | 3, then 2 while down, 3 again |
| **end to end** | **3,000,021 sent, 3,000,021 decisions, 3,000,021 distinct: 0 duplicates, 0 missing** (`cmd/verify`, read_committed); Postgres 3,000,021 rows = 3,000,021 distinct, 0 duplicated IDs (`make sinkcheck`: OK) |

Losing one broker costs a pause of about 8 seconds, once, and nothing else. It is not 0: the partitions led by the dead broker have no leader until the controller notices the missing heartbeats.

## (c) Two brokers killed ([tsv](phase-8-kill2.tsv), [txt](phase-8-kill2.txt), [generator log](phase-8-kill2-generator.log))

20,000 tx/s for 180 s (3,600,015 transactions). `docker kill` of `kafka-2` and `kafka-3` together at 40 s (only `kafka` is left: one replica, and one of three controller voters, so the metadata quorum is lost as well), started again 62 s later.

| | |
|---|---|
| produce during the outage | **0 records acknowledged for 67 s** (13:37:46 to 13:38:52, the brokers were started at 13:38:46); **0 produce errors**: the producer did not fail and did not get acknowledgements, it waited, buffered up to its 100,000-record limit and then blocked the generator in `Produce` |
| why nothing was accepted | `acks=all` with `min.insync.replicas=2`: the only remaining replica cannot satisfy an ISR of 2, and without a controller quorum it cannot shrink the ISR either |
| after the brokers returned | acknowledgements resumed 7 s after the start (a burst of 49,989 events in one second, the buffer) |
| engine | decisions 0 from the kill to 165 s; the group was back at 171 s (about 45 s after the brokers: the session timeout seen in phases 4, 6 and 7, not isolated again); one engine replica exited once with `exit status 1` and was started again by the restart policy; the backlog peaked at 2.5M records and drained at up to 123k decisions/s |
| **end to end** | **3,600,015 sent, 3,600,015 decisions, 3,600,015 distinct: 0 duplicates, 0 missing**; Postgres 3,600,015 rows = distinct, 0 duplicated IDs (`make sinkcheck`: OK) |

- **Metrics lie when the quorum is gone.** During the outage the exporter kept reporting 3 brokers and 0 under-replicated partitions (the `-` and flat values in the tsv): it had no live metadata to report from. A dashboard that shows green is not evidence in this state; the generator's acknowledgement rate is.
- **Availability against durability.** With min ISR 2 the cluster chose durability: while two of three brokers were down it accepted nothing, so every record the producer was ever told about exists on at least two brokers, and nothing it was not told about was half-written (0 missing, 0 duplicates after the return). The price is a full stop for as long as two brokers are gone: no writes at all, and the engine could not commit a single transaction. With min ISR 1 the surviving broker would have kept accepting writes on one copy; if that disk then died, those records would be gone although the producer had been told they were safe. A pipeline that must keep running through two failures needs more brokers or a lower min ISR and a business decision that it accepts the loss; for fraud decisions, I would rather stop and catch up.

## What this phase found in the code

- **A restore bug in cluster mode.** `restore` (state from the changelog) built its own client from the broker string and I had only split the comma list in the other places: with 3 brokers the restore client could not connect and an engine that gained a partition with a non-empty changelog died with `restore state of partitions [...]: context deadline exceeded`, then crash-looped. Found by the first two-broker kill (engines stuck with 900k lag); fixed (`cmd/engine/restore.go`) and both kill runs repeated. The numbers above are from the repeated runs.
- **A topic-creation race.** Right after `CreateTopic` on the cluster, `ListTopics` can still show no partitions, and the engine then tried to create `decisions` with 0 partitions (`INVALID_PARTITIONS`). `ensureTopics` now asks again for up to 10 s.
- **Restart policy.** The cluster override sets `restart: on-failure` for the engine, investigator and sink: the programs exit on errors they cannot recover from (one engine did in (c)), and with nothing to start them again the pipeline stays down. The single-broker setup has no such policy, as before.

## Caveats

- Investigators are not running in the two kill tests: at 80 calls/s per replica they need far longer than the run to finish the roughly 3% of suspicious decisions, and `make sinkcheck` would compare unfinished work. Their behaviour under broker failure is not tested here (phase 6 tested their own failures on one broker).
- Leader election time has a resolution of about 6 s (see (b)); the producer stall from the generator log is the better figure.
- Under-replicated counts come from kafka-exporter every 5 s; it exposes no active controller, offline-partition or ISR-shrink metric. The dashboard shows partitions without a leader, partitions below the min ISR and the smallest ISR per topic instead.
- Throughput steps are coarse and each was run once; (a) says the cost of replication shows up in latency and in the sink, not a scale figure. Three brokers on one machine cannot show scale-out.
- The investigation tables are empty in the kill runs (no investigators), so the `investigations` half of `make sinkcheck` compared 0 with 0.
