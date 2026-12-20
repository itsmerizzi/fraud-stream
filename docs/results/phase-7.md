# Phase 7: batch writes to Postgres

The sink (`cmd/sink`, design in the README) reads `decisions` and `investigation-results` in its own consumer group and writes them to Postgres 17 (`postgres:17.5-alpine`, default settings: fsync and `synchronous_commit` on, data on the container's disk). Same shared machine as the earlier phases (12 cores, 14 GB, other workloads running), so small differences are noise; each run was done once. Raw samples are in the `phase-7-*.tsv` files, summaries in `phase-7-*.txt`.

## (a) Strategies and batch sizes against a backlog ([tsv](phase-7-strategies.tsv))

`make sinkbench`: 1,000,000 decisions (generator at full speed with 1 engine replica, then the engine stopped), one sink replica in a new consumer group reading the whole backlog, tables emptied before each run. Rows/s is records divided by the time from the first record to the last commit (the Kafka offset commit included).

| Strategy \ batch size | 100 | 1,000 | 5,000 | 20,000 |
|---|---:|---:|---:|---:|
| `discard` (no database: parse + commit offsets) | 51,585 | 130,225 | 167,335 | 183,158 |
| `row` (one INSERT per row) | 3,918 | 4,346 | 4,663 | 5,229 |
| `multi` (multi-row INSERT) | 13,127 | 22,651 | 23,541 | 29,355 |
| `copy` (COPY into staging + INSERT SELECT) | 7,062 | 18,138 | 26,215 | 30,663 |

- **Batching is the whole story.** Row by row is 4 to 5k rows/s regardless of batch size (one round trip per row; the batch only amortizes the commit). Multi-row INSERT is 5x faster at 5,000 and COPY 5.6x. At 20,000 per batch COPY and multi-row are within noise of each other (30.7k against 29.4k).
- **Small batches hurt COPY most.** At 100 rows per batch COPY is slower than multi-row (7.1k against 13.1k): each flush creates and drops a temporary table and runs two extra statements, a fixed cost per batch. COPY wins only from a few thousand rows up, and its write-ahead log is also larger at 100 rows (515 bytes per row against 363, since the temp-table catalog changes are logged too).
- **Batch size against latency.** The batch fills in `size / arrival rate` or at the 200 ms interval. Going from 5,000 to 20,000 rows gains 17% (COPY) to 25% (multi-row) throughput but makes each flush four times longer and lets four times as many rows wait; at 10,000 rows/s a 5,000 batch means rows reach Postgres within about 0.5 s. 5,000 and 200 ms are the defaults.
- **What limits the best one.** Not the sink (18 to 22% of a core; `discard`, which does the same Kafka work and parsing, reaches 167k to 183k rows/s), not the network (local), not WAL volume: 364 bytes per row at 30k rows/s is 11 MB/s. The Postgres backend that runs the writer is at 75 to 85% of one core (`docker stats`, 100% = one core): the load is CPU of a single backend (forming tuples, two b-tree inserts per row, building WAL records). Checks:
  - **Second replica.** Two replicas (two backends, COPY, 5,000) read half the backlog each and finished 1,000,000 rows in about 22 s, about 45,000 rows/s together against 26,000 for one (one run, not in the table).
  - **Index.** Dropping the `card_id` index and keeping only the primary key: COPY went from 26.2k to 31.1k rows/s (+19%), multi-row from 23.5k to 33.6k (+43%). The random-key index is the expensive one; this is the measured cost of "one more index" (see the README).
- **Duplicates are cheap.** Reading the same 1,000,000 records again into tables that already had them (every row a duplicate, 0 inserted) ran at 44.6k rows/s (COPY) and 41.8k (multi-row), faster than the first insert, so a replay after a crash costs less than the original load.

## (b) Sustainable end-to-end run ([tsv](phase-7-steady.tsv), [txt](phase-7-steady.txt))

`make sinkrun SINK_SCENARIO=steady`: generator at 10,000 tx/s for 120 s (fraud ratio 0.005, 1,200,007 transactions), 1 engine, 1 investigator, 1 sink replica (COPY, 5,000 rows or 200 ms).

| | |
|---|---|
| produced / decisions / rows written (decisions) | 10,000 / 10,000 / 10,000 per s, steady from 15 s to the end |
| sink lag on `decisions` | 3,000 to 9,000 records, which is 0.3 to 0.9 s of traffic: the batch being collected and the exporter's scrape; no trend |
| engine lag | 200 to 800 records (as in phase 6) |
| batch size / flush p50 | about 5,000 records / 0.2 to 0.36 s (p99 0.51 s, the bucket edge) |
| `investigations` rows | 6,656 (55 per s), all arrived; equal to the investigator's results |
| sink memory | 95 to 150 MB resident, heap 60 to 130 MB |
| flush errors / offset commit errors | 0 / 0 |
| after the run | `make sinkcheck`: 1,200,007 rows = 1,200,007 distinct decisions in Kafka, 6,656 = 6,656, 0 duplicated IDs, 0 orphans: OK |

A flush of 5,000 rows takes about 0.3 s against an arrival of 5,000 rows per 0.5 s, so one replica is at 60 to 70% busy at this rate. The capacity from (a) is about 26k rows/s per replica, about 45k with two.

## (c) Slow database ([tsv](phase-7-slowdb.tsv), [txt](phase-7-slowdb.txt))

Same load for 150 s (1,500,002 transactions). At 60 s a second session ran `LOCK TABLE decisions IN ACCESS EXCLUSIVE MODE` and held it for 60 s, so every flush blocked on its INSERT.

| | before | locked (about 62 to 120 s) | after |
|---|---|---|---|
| rows written per s | 10,000 | **0** | 15,000 to 25,000, then 0 once drained |
| sink lag on `decisions` | 4,000 to 8,000 | grows about 10,000/s to **626,000** | 12 (the floor) about 50 s after the lock ended |
| records buffered in the replica | 4,000 to 5,200 | **flat at 5,188** | 5,000, then 0 |
| sink resident memory | 100 to 130 MB | **flat at 141 MB** | up to 199 MB (heap 178 MB) during the catch-up, then back down |
| flush p99 | 0.5 s | no flush finished | one flush of 32 to 64 s (p99 55 s) when the lock ended |
| engine throughput / lag | 10,000 / 230 to 630 | 10,000 / 220 to 520 | 10,000, then drained |
| flush errors | 0 | 0 (the flush waits, it does not fail) | 0 |

- **Lag grew, memory did not.** The replica held one batch (5,188 records) for the whole minute while 626,000 records piled up in Kafka. Its resident memory stayed at 141 MB. The 199 MB peak came at recovery, when fetches ran at several times the arrival rate; I did not break it down further.
- **The engine did not notice**: 10,000 decisions/s throughout.
- **Recovery** took about 50 s: the backlog of 626k records drained at up to 25k rows/s on top of the live 10k.
- The lock lasted 60 s and the sink survived it in the group; a block longer than the rebalance timeout (60 s default in franz-go) while another replica joins would eventually make the group drop the blocked replica, and its batch would be redone by the next owner (harmless, idempotent). I did not test that.
- Final `make sinkcheck`: 1,500,002 = 1,500,002 distinct, 8,894 = 8,894, OK.

## (d) Kill test ([tsv](phase-7-kill.tsv), [txt](phase-7-kill.txt))

`make sinkrun SINK_SCENARIO=kill`: same 120 s load, 2 sink replicas. `docker kill` (SIGKILL) of replica 1 at 44 s and of replica 2 at 83 s, each started again 5 s later.

| | |
|---|---|
| decisions in Kafka (distinct) / rows in Postgres / duplicated IDs | 1,199,998 / **1,199,998** / **0** |
| investigations: suspicious with a result / rows / orphans | 6,656 / **6,656** / 0 |
| `make sinkcheck` | OK |
| duplicates the restarted replicas had to absorb | 0 in the counters of the surviving processes (their counters restarted with them, the killed processes' counters are lost) |

- **The group stalled for about 60 s.** Rows written fell from 10,000/s to 0 between 50 s and 115 s and the lag reached 684,000 before it drained (back to the floor at 132 s). The cause is the consumer group, not Postgres: a SIGKILLed member is only noticed after its session timeout (45 s in franz-go), the rebalance stops every member, and the second kill came in the middle of it. Nothing was lost.
- **I did not see a replayed batch in this run**, so the kill test itself does not show a duplicate being absorbed: both kills landed where the offsets had been committed (a flush is about 0.3 s in a 0.5 s cycle, so the window between the database commit and the offset commit is a few milliseconds). What proves idempotence is `TestWriteIsIdempotent` (all strategies, with a repeated ID inside a batch and a second write of the same rows, `make test-db`) and the all-duplicates re-read in (a): 1,000,000 duplicates, 0 rows added.

## Not done or unsure

- One run of each case. The two-replica and no-index checks in (a) were run once by hand, with the commands in this document's description, and are not in the TSV.
- The sink's memory was not profiled; the peaks above are resident set sizes and Go heap in use.
- WAL, CPU and rows/s come from `docker stats` samples (about every 2 s) and the sink's own summary; the machine is shared.
