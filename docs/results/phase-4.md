# Phase 4: exactly-once with Kafka transactions

Phase 2 committed offsets after the decisions were acknowledged, so a crash between the two re-ran the batch and produced duplicate decisions. The engine now has two modes (`-mode` / `ENGINE_MODE`):

- `at-least-once`: the phase 2 behaviour, kept for comparison.
- `exactly-once` (default): `kgo.GroupTransactSession` with a stable transactional ID per replica (`fraud-engine-<hostname>`). Each poll is one transaction: begin, produce the decisions, commit the consumed offsets inside the transaction, end. A rebalance during a transaction, or a produce error, aborts it; the client then rewinds to the committed offsets and the batch is decided again. A produce error no longer kills the process in this mode (an error from ending the transaction still does, because the client says the transactional ID is unusable). `decisions` is read with `read_committed` by `cmd/detection` and `cmd/verify`.

## Kill test

`make killtest MODE=... ` (`scripts/killtest.sh`): fresh stack, 3 engine replicas, one generator sending exactly 5,000,000 transactions at 50,000/s (about 100 s), `docker kill` (SIGKILL) of replica 1 at about 15 s and of replica 2 at about 46 s, each restarted 5 s later, wait for lag 0, then `cmd/verify` (read_committed, from the start). Raw output: [killtest-at-least-once.txt](killtest-at-least-once.txt), [killtest-exactly-once.txt](killtest-exactly-once.txt).

| mode | sent | decisions | distinct IDs | duplicates | missing |
|---|---:|---:|---:|---:|---:|
| at-least-once | 5,000,000 | 5,000,084 | 5,000,000 | **84** | 0 |
| exactly-once | 5,000,000 | 5,000,000 | 5,000,000 | **0** | **0** |

The first at-least-once run (not saved) gave 89 duplicates; the number depends on how many batches were in flight when the replica died. At-least-once never loses a decision, it repeats some. In exactly-once the engine logged 9 aborted transactions (the rebalances that followed the kills); their decisions were never visible to `read_committed` readers and the batches were decided again by the new owner.

Both modes needed a long catch-up after a kill (lag was about 4M when the generator ended): a SIGKILLed member holds its partitions until its session times out, and only then do the survivors take them over.

## Throughput and latency versus phase 3

Same method as phase 3 (`scripts/stress.sh`, 6 generators, 90 s per step measured in its last 30 s, fresh stack per run, same machine shared with everything else). p99 is record creation to decision acknowledged; in exactly-once the decision counts as done when its transaction commits. Raw output: [stress-eos-1-replica.tsv](stress-eos-1-replica.tsv), [stress-eos-3-replicas.tsv](stress-eos-3-replicas.tsv). One run each, so differences of a few percent are noise.

### 1 replica

| target/s | phase 3 consumed/s | exactly-once consumed/s | phase 3 p99 | exactly-once p99 |
|---:|---:|---:|---:|---:|
| 50,000 | 50,001 | 49,989 | 0.10 s | 0.13 s |
| 100,000 | 100,156 | 100,007 | 0.20 s | 0.24 s |
| 125,000 | 125,305 | 124,874 | 0.26 s | 0.71 s |
| 150,000 | 132,741 (growing) | 127,724 (growing) | 14.6 s | 16.3 s |

### 3 replicas

| target/s | phase 3 consumed/s | exactly-once consumed/s | phase 3 p99 | exactly-once p99 |
|---:|---:|---:|---:|---:|
| 100,000 | 100,007 | 100,010 | 0.03 s | 0.08 s |
| 200,000 | 199,898 | 200,043 | 0.07 s | 0.11 s |
| 300,000 | 300,070 | 299,914 | 0.09 s | 0.19 s |
| 350,000 | 353,318 | 349,299 | 1.02 s | 0.41 s |
| 400,000 | 388,030 (growing) | 378,607 (growing) | 8.0 s | 4.1 s |

Maximum sustainable stays at **about 125k/s for 1 replica and 350k/s for 3**, the same steps as phase 3. The saturated ceiling drops by about 4% (132.7k to 127.7k per replica; 388k to 379k for three). The visible cost is latency: p99 is 1.2x to 2.7x higher below saturation (0.03 to 0.08 s at 100k/s on three replicas), and the transaction commit is the floor of that. The 350k/s p99 being lower than phase 3 is not an effect of transactions; it is run-to-run noise near saturation, where p99 depends on how close to the edge the machine happened to be.

## What the cost is and why

- **One commit round trip per batch.** A transaction needs `AddPartitionsToTxn`, the produce requests, `TxnOffsetCommit` and `EndTxn`, and `End` waits for all of it (it also forces a heartbeat). The poll loop waits for that before it takes the next batch, which is where the extra latency comes from: every record waits for its whole batch to commit, not just for its own ack.
- **Transaction markers.** The broker writes a commit marker into every partition of `decisions` the transaction touched (up to 12). Markers take offsets (offsets in `decisions` are no longer dense) and a little disk and replication work, and a `read_committed` reader cannot pass an open transaction (the last stable offset).
- **Batch size amortises it.** Over the three-replica run the engine averaged about 1,190 records per transaction (102k commits for 121M records), so the fixed cost per commit is spread thin and throughput barely moves. At low rates batches are small and the cost per record is higher, but the engine is idle then anyway. Throughput is therefore almost unchanged because the single-core JSON loop, not Kafka, is still the limit (phase 3).
- **Trade-off if tuned:** a larger batch (more bytes per fetch or more records per poll) means fewer commits and a bit more throughput, but a longer time to the first visible decision and more work to redo after an abort. A smaller batch gives lower latency and more commits per second. Nothing was tuned in this phase; the batch is whatever one poll returns.

## Caveats

- State is still in memory and is not part of the transaction. If a batch is aborted and decided again, the same events are applied to the per-card state twice, so a velocity decision can differ between attempts. That is invisible to the counting here (every transaction still gets exactly one visible decision) but is a correctness gap that the changelog topic of phase 5 has to close.
- The verifier assumes every decision belongs to a transaction the generator sent, so it only makes sense on a fresh stack; `killtest.sh` starts from one.
- The transactional ID depends on the hostname. A restarted container (`docker start`) keeps it and fences the old instance; a re-created container gets a new ID and the old one's open transaction is aborted by the broker after its timeout, which blocks `read_committed` readers until then. Use `-transactional-id` to pin it.
- Single broker, so the transaction log replication factor and min ISR are 1 (already set in `docker-compose.yml`); that says nothing about broker failure, which is phase 8.
