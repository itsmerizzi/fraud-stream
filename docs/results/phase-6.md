# Phase 6: investigation queue (slow workers, backpressure, retry, DLQ)

Every suspicious decision is investigated by calling `riskapi`, a simulated service (default 50 ms + up to 250 ms latency, capacity 100 requests/s). The investigator is its own consumer group on `decisions`; design and flags are in the README.

Same machine as the earlier phases (shared with other workloads). All runs: `make investigate SCENARIO=<name>` (`scripts/investigate.sh`), 1 engine replica, generator at 1,000 tx/s with fraud ratio 0.05 for 180 s (240 s for degrade), about 6,500 suspicious decisions (3.6%, 30 to 45 per second). Investigator defaults: 32 in flight, max pending 128, client rate limit 80/s per replica, timeout 3 s, retry delays 2 s, 8 s, 30 s (4 attempts). One run each, so small differences are noise. Per-5-s samples are in `phase-6-<scenario>.tsv`, the summaries in `phase-6-<scenario>.txt`.

Every run ends with `make investcheck`: all four report `missing=0 both=0 unknown=0`.

## (a) Steady state ([tsv](phase-6-steady.tsv), [txt](phase-6-steady.txt))

| | |
|---|---|
| suspicious decisions | 6,480 |
| results | 6,480 (0 retries, 0 DLQ, 0 extra records) |
| investigation throughput | 37 calls/s (equal to the arrival rate; limit 80/s) |
| call latency p50 / p99 | 0.18 s / 0.32 s (p99 is the upper edge of the histogram bucket; the service gives at most 0.30 s) |
| in-flight calls / pending records (max) | up to 32 / 59 |
| engine throughput | 1,000/s, engine lag about 70 records |

The investigator group's lag reads 200 to 1,500 records in steady state. That is not backlog: commits happen every second and the exporter scrapes every 5 s, which at 1,000 decisions/s is a few hundred records, and the group's lag never goes below 12 because of the transaction commit markers a consumer never sees.

## (b) Degradation ([tsv](phase-6-degrade.tsv), [txt](phase-6-degrade.txt))

At 60 s `make risk-set` raised the latency to 500 ms + up to 2 s (about 10x on average); at 125 s it went back to 50 ms + 250 ms.

| | before (20 to 55 s) | degraded (85 to 125 s) | after |
|---|---:|---:|---|
| call p50 | 0.18 s | 1.5 s | 0.18 s |
| call p99 | 0.32 s | 2.5 s (5 s bucket edge: no timeouts, max latency 2.5 s < 3 s) | 0.32 s |
| capacity of 32 workers | about 180/s | about 21/s (arrival 30 to 45/s) | |
| investigator lag | about 300 | grows to **33,685** at 125 s | back to the floor by 157 s |
| pending records | 2 to 40 | 93 to 149 (limit 128 + one poll) | 0 |
| paused partitions | 0 | **48** (12 partitions x 4 topics), from 80 s to 146 s | 0 |
| engine throughput | 1,000/s | 1,000/s | 1,000/s |
| engine lag (avg) | 74 | 62 | |
| investigator heap (max) | 261 MB | 274 MB | |

- **Lag grew, memory did not.** The backlog sits in Kafka (33,685 records) while the replica holds at most about 150 unfinished records; the heap peak (about 270 to 290 MB in this run and in steady state) does not follow the lag. Most of it is the franz-go fetch buffers and Go garbage, not the queue: I did not break the heap down.
- **Pausing worked as designed**: fetching paused when pending reached 128 and resumed at 64; it paused later than the first lag growth (65 s) because the first 30 s of degraded latency still fit under the limit.
- **The engine did not notice**: consumed 1,000/s throughout, its lag between 40 and 90 records.
- **Recovery**: the 33k backlog drained in about 30 s after the latency went back (the client limit of 80/s against 37/s arrival leaves 43/s, plus bursts), and the whole run had 8,840 suspicious decisions, 8,840 results.

## (c) Failures ([tsv](phase-6-failures.tsv), [txt](phase-6-failures.txt))

Service with 30% 500s and 10% timeouts (hung for 10 s, client timeout 3 s) for the whole run.

| | |
|---|---:|
| suspicious decisions | 6,480 |
| calls: ok / 500 / timeout | 6,332 / 2,804 / 1,028 (10,164 calls) |
| retries: level 1 / 2 / 3 | 2,411 / 911 / 362 |
| results | 6,332 |
| **DLQ** | **148** (2.3%; four attempts at 40% failure would give 2.6%) |
| result + DLQ | 6,480 = suspicious, `both=0 missing=0` |
| call p99 | 4.9 s (timeouts at 3 s) |
| peak pending / paused partitions | 107 / 35 |
| engine throughput / lag | 1,000/s / at most 92 |

The retry counts fall about 2.6x per level (2,411, 911, 362), which is the 40% failure rate applied to each pass. The retry delays are visible in `retry_lag` (up to 569 records waiting in the retry topics). DLQ records carry `x-error`, `x-attempt` and `x-source`.

## (d) Kill test ([tsv](phase-6-kill.tsv), [txt](phase-6-kill.txt))

2 replicas with 5% 500s. `docker kill` of replica 1 at 44 s and of replica 2 at 83 s, each started again 5 s later.

| | |
|---|---:|
| suspicious decisions | 6,480 |
| with a result | 6,479 |
| DLQ only | 1 (a record that failed four times at 5% each: bad luck, not a loss) |
| both / missing / unknown | 0 / 0 / 0 |
| **extra result records** | **637** (same transaction ID and score, written twice) |
| extra DLQ records | 1 |

- **Nothing lost.** Offsets are committed only up to the oldest finished record, so the replicas that took over re-read everything the dead ones had not committed.
- **Not duplicate-free at the record level.** After a crash, records that were already produced but not yet committed are investigated again. The 637 copies carry the same key and the same score; the results topic is compacted, so they collapse to one per transaction, but a reader that does not compact sees both. `make investcheck` reports them and fails only with `ARGS=-strict`. The write is idempotent by key, not transactional (reasoning in the README).
- **I did not find out why there are 637.** A first run of the same scenario before I made workers skip records of revoked partitions also gave 637 ([phase-6-kill-v1.txt](phase-6-kill-v1.txt)), so that change did not matter here. I expected a few dozen per kill from the 1 s commit interval; 637 is more than that and identical across two runs, which I cannot explain without looking at which instance wrote the copies. Treat it as open.
- **Group stall.** Both kills stalled the whole group for the session timeout (45 s): while the dead member is still in the group, the next rebalance waits for it. Investigator lag peaked at 117,800 at 142 s and was back at the floor at 223 s. Retry-topic partitions get a `lag` that the exporter reports as 0 or negative for partitions never committed (kafka-consumer-groups shows 0), so the script treats it as drained.
- **429s appeared on their own** (176 of 5,521 calls): two replicas with a limit of 80/s each can send 160/s to a service that accepts 100/s, which happens while both drain the backlog after the stall. The bucket halves its rate on every 429; the 429s went through the normal retry path. Per-replica limits have to add up below the capacity.
- The engine kept 1,000/s (lag at most 119).

## Caveats

- (a) to (c) ran before a small change (workers skip records of revoked partitions); the change only touches rebalance paths, which those runs did not exercise. (d) ran with it.
- The exporter lag has a floor of 12 and a lag of a few hundred in steady state (see (a)).
- One run each; the single broker and the 1,000 tx/s load are far from the engine's limit, because the point was the investigator, not the engine.
- The risk service is simulated: its capacity, errors and latency are what I set.
