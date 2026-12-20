#!/bin/sh
# Phase 7 (a): throughput of the write strategies against a backlog. Resets the stack (it wipes the
# broker and Postgres), fills `decisions` with COUNT decisions (generator + engine), stops the engine,
# then for every strategy x batch size empties the tables and runs one sink replica in a new consumer
# group that reads the whole backlog and exits when idle. One row per run goes to
# docs/results/phase-7-strategies.tsv. Postgres and sink CPU are averages of `docker stats` samples
# taken during the run (100% = one core); WAL is what Postgres wrote per row.
#   scripts/sinkbench.sh [COUNT]
set -eu
export LC_ALL=C
COUNT=${1:-1000000}
STRATEGIES=${STRATEGIES:-"discard row multi copy"}
SIZES=${SIZES:-"100 1000 5000 20000"}
OUT=docs/results/phase-7-strategies.tsv
PROM=http://localhost:9090/api/v1/query
PSQL="docker compose exec -T postgres psql -U fraud -d fraud -At"

docker compose --profile '*' down >/dev/null 2>&1
docker rm -f generator-1 sinkbench >/dev/null 2>&1 || true
docker compose up -d --wait
docker compose --profile engine up -d engine
sleep 30
docker compose --profile generator run --rm --name generator-1 generator -count="$COUNT" -rate=0 -fraud-ratio=0.01 -seed=1 | tail -n 2
echo "waiting for the engine to decide everything"
calm=0
while [ $calm -lt 3 ]; do
  lag=$(curl -s --data-urlencode 'query=sum(kafka_consumergroup_lag{consumergroup="fraud-engine",topic="transactions"})' $PROM | sed -n 's/.*"value":\[[^,]*,"\([^"]*\)"\].*/\1/p')
  if awk -v l="${lag:-1}" 'BEGIN { exit !(l <= 0) }'; then calm=$((calm + 1)); else calm=0; fi
  sleep 5
done
docker compose --profile engine stop engine >/dev/null

printf 'strategy\tbatch\trows_per_s\telapsed_s\trecords\tinserted\tpostgres_cpu_pct\tsink_cpu_pct\twal_bytes_per_row\n' >"$OUT"
pg=$(docker compose ps -q postgres)
for s in $STRATEGIES; do
  for b in $SIZES; do
    $PSQL -c 'TRUNCATE decisions, investigations' >/dev/null
    $PSQL -c 'CHECKPOINT' >/dev/null
    wal0=$($PSQL -c 'SELECT pg_current_wal_lsn()')
    : >"$OUT.stats"
    (while :; do docker stats --no-stream --format '{{.Name}} {{.CPUPerc}}' "$pg" sinkbench 2>/dev/null >>"$OUT.stats" || true; done) &
    sampler=$!
    line=$(docker compose --profile sink run --rm --no-deps --name sinkbench \
      -e SINK_STRATEGY="$s" -e SINK_BATCH_SIZE="$b" -e SINK_GROUP="bench-$s-$b" -e SINK_EXIT_WHEN_IDLE=5s \
      sink 2>&1 | sed -n 's/^summary: //p')
    kill $sampler 2>/dev/null || true
    wait $sampler 2>/dev/null || true
    wal=$($PSQL -c "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '$wal0')")
    get() { echo "$line" | tr ' ' '\n' | sed -n "s/^$1=//p"; }
    rows=$($PSQL -c 'SELECT count(*) FROM decisions')
    cpu() { awk -v n="$1" 'index($1, n) { gsub("%", "", $2); if ($2 + 0 > 0) { s += $2; c++ } } END { if (c) printf "%.0f", s / c; else printf "-" }' "$OUT.stats"; }
    # the sink container is "sinkbench", Postgres' name ends in -postgres-1
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$s" "$b" "$(get rows_per_s)" "$(get elapsed | tr -d s)" "$(get records)" "$(get inserted)" \
      "$(cpu postgres)" "$(cpu sinkbench)" "$(awk -v w="$wal" -v r="$rows" 'BEGIN { if (r > 0) printf "%.0f", w / r; else printf "-" }')" | tee -a "$OUT"
    [ "$s" = discard ] || [ "$rows" = "$(get inserted)" ] || echo "WARNING: rows in table $rows != inserted $(get inserted)"
  done
done
rm -f "$OUT.stats"
