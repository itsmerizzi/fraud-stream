# Phase 5: state in a changelog topic, amount and impossible-travel rules

Two problems were open after phase 4: a replica that gains a partition started with empty state for its cards, and an aborted batch that was read again was applied to the in-memory state twice. Now, in exactly-once mode, every batch writes the cards it changed to the compacted topic `engine-state-changelog` (same partition count as `transactions`, one record per card, each record produced to the partition it was consumed from) inside the same transaction as the decisions and offsets. On assignment the engine reads that changelog partition from start to end with `read_committed` before it processes any record of the partition. On abort the store puts back the pre-batch copy of every card the batch touched. At-least-once mode is unchanged (memory only, no changelog). Design and flags are in the README.

Same machine as the earlier phases (12 cores, 14 GB, shared with other workloads; the load average was 1 to 25 during the runs and one early attempt was thrown away because the host froze for minutes). One run each, so small differences are noise.

## (a) Rebalance from 1 to 3 replicas

1 replica under 50,000 tx/s over 1M cards, then `make engine REPLICAS=3` at about 55 s. Log: [rebalance-1-to-3.txt](rebalance-1-to-3.txt).

| | cards |
|---|---:|
| dropped from replica 1's memory (8 partitions moved) | 623,422 |
| restored by replicas 2 and 3 from the changelog | **623,422** |

Every moved card came back (155,595 + 467,827 dropped, the eight per-partition restore lines add up to the same number). Nothing starts empty any more: in phase 2 the same step dropped 407,667 cards that had no copy anywhere.

Restore time per partition (a partition is read from its start; the changelog partition holds about 228k records for about 78k cards, because compaction had not run yet):

| partitions restored together | time |
|---|---:|
| 4 | 203 ms |
| 5 | 196 ms |
| 6, 9, 10 | 517 ms |
| 7, 8, 11 | 452 ms |

Restore blocks the replica's fetching of the new partitions only, and the group heartbeats while it runs. It scales with the size of the changelog partition until compaction shrinks it to one record per card.

## (b) Kill test, exactly-once

`make killtest MODE=exactly-once` (3 replicas, 5,000,000 transactions at 50,000/s, replica 1 killed at 15 s and replica 2 at 46 s, each restarted 5 s later). Raw: [killtest-phase5-exactly-once.txt](killtest-phase5-exactly-once.txt). The new `cmd/statecheck` replays the whole `transactions` topic partition by partition through the same rules with fresh state and compares each published decision with the replay. The same test with the phase 4 code (commit 1901943) is in [killtest-phase4-code-exactly-once.txt](killtest-phase4-code-exactly-once.txt) and [statecheck-phase4-code.txt](statecheck-phase4-code.txt) (its engine has only the velocity rule, so only the velocity line means something).

| code | decisions | duplicates | missing | aborted txns | velocity false alarms | velocity missed flags |
|---|---:|---:|---:|---:|---:|---:|
| phase 4 | 5,000,000 | 0 | 0 | 9 | **78,470** | 221,984 |
| phase 5 | 5,000,000 | **0** | **0** | 3 | **0** | 5 |

0 duplicates and 0 missing still hold. The velocity false alarms of phase 4 come from batches counted twice after an abort and from replicas that started a moved partition with state of their own events only; the missed flags are the same empty-state effect (detections that needed events the new owner never saw). With the changelog and the undo both are gone. The 5 remaining missed flags are, I believe, the periodic sweep freeing a card's old events before a back-dated event of that card arrives (the generator back-dates travel patterns by up to 10 minutes); I did not trace them one by one. The amount and travel rules show 0 and 0 against the replay.

## (c) Detection per pattern

One replica, 10 minutes at 300 tx/s over 20,000 cards, fraud ratio 5% (`make generate RATE=300 DURATION=10m ARGS="-cards=20000 -fraud-ratio=0.05 -seed=7"`, then `make detection`). 300/s is far below the sustainable rate: a low per-card rate keeps the velocity rule from firing on ordinary traffic (at 50,000/s over 1M cards about 10% of legit events fire it by chance), and few cards give them enough history for the spike rule. Raw: [detection-phase5.txt](detection-phase5.txt).

| pattern | transactions | flagged | missed | instances caught | rules that fired |
|---|---:|---:|---:|---:|---|
| velocity_burst | 7,860 | 6,485 (82.5%) | 1,375 | 390 / 390 | velocity 6,484 |
| amount_spike | 375 | 170 (45.3%) | 205 | 170 / 372 | amount_spike 170 |
| impossible_travel | 772 | 386 (50.0%) | 386 | 383 / 383 | impossible_travel 386 |
| legit | 170,994 | 2,472 (**1.45%** false positives) | | | velocity 2,150, impossible_travel 325 |

Reading it:

- A burst can only be flagged from its 5th transaction (16 of 20 = 80% ceiling) and a travel pair only on its second (50% ceiling), so per-instance numbers are what counts: every burst and every travel pair was caught.
- Amount spikes: 170 of 372 caught. The misses are cards with fewer than 5 earlier transactions (`-spike-min-history`), which the rule skips on purpose; on a 10-minute run many cards are still young. Every spike on a card with history was caught (a spike is at least 20x the usual amount, the threshold is 10x). I did not separate the two groups in the numbers; that is the explanation, not a measurement.
- Legit false positives: the 325 `impossible_travel` hits are, I believe, legit transactions at home right after an injected travel pair (the card was "abroad" 1 to 10 minutes before), which the rule rightly flags and the label calls legit. The 2,150 `velocity` hits are legit transactions that landed in a burst window or in a random cluster of 5 events in 60 s. I did not verify either breakdown per transaction.

## (d) Throughput and p99 versus phase 4

Same method as phase 4 (`make stress`, 6 generators, 90 s steps measured in the last 30 s, fresh stack, exactly-once). Raw: [stress-phase5-1-replica.tsv](stress-phase5-1-replica.tsv), [stress-phase5-3-replicas.tsv](stress-phase5-3-replicas.tsv).

### 1 replica

| target/s | phase 4 consumed/s | phase 5 consumed/s | phase 4 p99 | phase 5 p99 |
|---:|---:|---:|---:|---:|
| 50,000 | 49,989 | 50,078 | 0.13 s | 0.19 s |
| 100,000 | 100,007 | 92,109 (growing) | 0.24 s | 16.3 s |

### 3 replicas

| target/s | phase 4 consumed/s | phase 5 consumed/s | phase 4 p99 | phase 5 p99 |
|---:|---:|---:|---:|---:|
| 100,000 | 100,010 | 99,982 | 0.08 s | 0.07 s |
| 200,000 | 200,043 | 200,056 | 0.11 s | 0.13 s |
| 300,000 | 299,914 | 292,397 (growing) | 0.19 s | 4.1 s |

(The ramp stops at the first rate that cannot be sustained, so phase 5 has no 125k step for one replica and no 350k step for three.) Maximum sustainable falls from **about 125k to somewhere between 50k and 100k for 1 replica, and from 350k to between 200k and 300k for 3**. The saturated ceiling falls from 127.7k to about 92k per replica (-28%) and from 379k to about 292k for three (-23%). The steps below saturation barely move in p99.

### Cost of the changelog

- **About twice the records produced.** A batch is about 1,000 records over 1M cards, so almost every record touches a different card and produces one changelog record next to its decision. That is an extra `Produce` call, key allocation, encode, lz4 and broker write per transaction, on top of a single-core loop that was already the limit in phase 3. The count is visible as `engine_changelog_records_total`; I did not measure the split between the changelog and the other additions below.
- **Other costs added in the same phase**: two more JSON fields to decode, three rules instead of one, a copy of every touched card for the undo, and a bigger heap per card. A first profile of one replica under load (before a fix, [profile-phase5-1-replica.txt](profile-phase5-1-replica.txt)) had about 35% of the CPU in GC scanning, caused by `[]time.Time` slices (each `time.Time` holds a pointer). Storing the times as `int64` nanoseconds raised the single-replica ceiling from about 88k to 92k; the numbers above are with that change.
- **Not tuned**: batch size, linger and the amount of state per card are as in phase 4; a smaller card (no event list for cards that are idle) or batching changelog writes per card per N batches would cost less.

## Caveats

- Restore reads the whole changelog partition: the time grows with uncompacted history and compaction runs on the broker's schedule (default topic settings, nothing tuned).
- Cards are never evicted from state or from the changelog (`shortcut:` comment in `internal/engine/state.go`); only their velocity events are freed.
- A franz-go hang was seen once: during a host freeze of about 6 minutes a replica stayed inside `GroupTransactSession.End` waiting for a forced heartbeat after its session had expired, and never rejoined. That run was discarded; it happened with the same transaction code as phase 4 and I did not reproduce it.
- Single broker, as before; the changelog has replication factor 1.
