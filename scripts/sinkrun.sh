#!/bin/sh
# Phase 7 runs (b) to (d). Resets the stack (it wipes the broker and Postgres), starts the engine, the
# investigators and the sink replicas, sends a load, applies the events of the scenario, waits for every
# queue to drain and runs sinkcheck. One row every 5 s goes to docs/results/phase-7-<scenario>.tsv,
# the summary to docs/results/phase-7-<scenario>.txt.
#   scripts/sinkrun.sh steady    sustainable rate, nothing goes wrong                         (b)
#   scripts/sinkrun.sh slowdb    a lock on decisions held for LOCK_SECONDS, from t=60 s       (c)
#   scripts/sinkrun.sh kill      SIGKILL each of 2 sink replicas, restarted 5 s later         (d)
# Knobs (environment): RATE tx/s (10000), DURATION s (120), FRAUD ratio (0.005), SINKS (1; 2 for kill),
# STRATEGY (copy), BATCH (5000), LOCK_SECONDS (60). Exit status is sinkcheck's.
set -eu
export LC_ALL=C # awk prints decimal points, not commas
SCENARIO=${1:-steady}
RATE=${RATE:-10000}
DURATION=${DURATION:-120}
FRAUD=${FRAUD:-0.005}
SINKS=${SINKS:-1}
[ "$SCENARIO" = kill ] && SINKS=${SINKS_KILL:-2}
STRATEGY=${STRATEGY:-copy}
BATCH=${BATCH:-5000}
LOCK_SECONDS=${LOCK_SECONDS:-60}
OUT=docs/results/phase-7-$SCENARIO
PROM=http://localhost:9090/api/v1/query
SG=fraud-sink

q() { curl -s --data-urlencode "query=$1" $PROM | sed -n 's/.*"value":\[[^,]*,"\([^"]*\)"\].*/\1/p'; }
# n QUERY: the value with 2 decimals, "-" when Prometheus has none.
n() { v=$(q "$1"); if [ -z "$v" ] || [ "$v" = NaN ]; then printf -- -; else awk -v v="$v" 'BEGIN { printf "%.2f", v }'; fi; }

START=0
sample() {
  t=$(( $(date +%s) - START ))
  printf '%s' "$t" >>"$OUT.tsv"
  for expr in \
    'sum(rate(generator_records_produced_total[15s]))' \
    'sum(rate(engine_decisions_total[15s]))' \
    'sum(kafka_consumergroup_lag{consumergroup="fraud-engine",topic="transactions"})' \
    "sum(kafka_consumergroup_lag{consumergroup=\"$SG\",topic=\"decisions\"})" \
    "sum(kafka_consumergroup_lag{consumergroup=\"$SG\",topic=\"investigation-results\"})" \
    'sum(rate(sink_rows_written_total{table="decisions"}[15s]))' \
    'sum(rate(sink_rows_written_total{table="investigations"}[15s]))' \
    'sum(sink_buffered_records)' \
    'histogram_quantile(0.5, sum by (le) (rate(sink_flush_duration_seconds_bucket[15s])))' \
    'histogram_quantile(0.99, sum by (le) (rate(sink_flush_duration_seconds_bucket[15s])))' \
    'histogram_quantile(0.5, sum by (le) (rate(sink_batch_rows_bucket[15s])))' \
    'sum(sink_flush_errors_total)' \
    'sum(sink_rows_received_total) - sum(sink_rows_written_total)' \
    'max(process_resident_memory_bytes{job="sink"}) / 1048576' \
    'max(go_memstats_heap_inuse_bytes{job="sink"}) / 1048576' \
    "sum(kafka_consumergroup_lag{consumergroup=\"fraud-investigator\",topic=\"decisions\"})"; do
    printf '\t%s' "$(n "$expr")" >>"$OUT.tsv"
  done
  printf '\n' >>"$OUT.tsv"
}

kill_sink() {
  victim=$(docker compose --profile sink ps -q sink | sed -n "${1}p")
  echo "$(( $(date +%s) - START ))s: docker kill sink replica ${victim%"${victim#????????????}"}"
  docker kill "$victim" >/dev/null
  (sleep 5; docker start "$victim" >/dev/null) &
}
lock_table() {
  echo "$(( $(date +%s) - START ))s: lock on decisions for ${LOCK_SECONDS}s"
  docker compose exec -T postgres psql -U fraud -d fraud -c "LOCK TABLE decisions IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep($LOCK_SECONDS)" >/dev/null &
}
# tick SECONDS: scenario events, called once per sample.
tick() {
  case "$SCENARIO:$1" in
    slowdb:6[0-9]) [ -f "$OUT.state" ] || { : >"$OUT.state"; lock_table; } ;;
    kill:4[0-9]) [ -f "$OUT.state" ] || { : >"$OUT.state"; kill_sink 1; } ;;
    kill:8[0-9]) if [ -f "$OUT.state" ] && [ ! -f "$OUT.state2" ]; then : >"$OUT.state2"; kill_sink 2; fi ;;
  esac
}

docker compose --profile '*' down >/dev/null 2>&1
docker rm -f generator-1 >/dev/null 2>&1 || true
rm -f "$OUT.tsv" "$OUT.state" "$OUT.state2"
docker compose up -d --wait
echo "== $SCENARIO: rate=$RATE/s duration=${DURATION}s fraud=$FRAUD sinks=$SINKS strategy=$STRATEGY batch=$BATCH"
docker compose --profile engine up -d engine
docker compose --profile investigator up -d riskapi investigator
sleep 30 # compile, topic creation
SINK_STRATEGY=$STRATEGY SINK_BATCH_SIZE=$BATCH docker compose --profile sink up -d --scale sink="$SINKS" sink
sleep 20 # compile, join and assignment
printf 't\tproduced/s\tdecisions/s\tengine_lag\tsink_lag_decisions\tsink_lag_results\trows_decisions/s\trows_investigations/s\tbuffered\tflush_p50_s\tflush_p99_s\tbatch_rows_p50\tflush_errors\tduplicates_absorbed\trss_mb\theap_mb\tinvestigator_lag\n' >"$OUT.tsv"

docker compose --profile generator run -d --name generator-1 generator -rate="$RATE" -duration="${DURATION}s" -fraud-ratio="$FRAUD" -seed=1 >/dev/null
START=$(date +%s)
while [ "$(docker inspect -f '{{.State.Running}}' generator-1)" = true ]; do
  tick $(( $(date +%s) - START ))
  sample
  sleep 5
done
SENT=$(docker logs generator-1 2>&1 | sed -n 's/^summary: sent=\([0-9]*\) .*/\1/p')
docker rm -f generator-1 >/dev/null
echo "generator sent $SENT transactions"

# Drain: engine and sink lag back at the floor (12 on decisions: one transaction commit marker per
# partition that a consumer never sees; <= 0 or no series elsewhere) twice in a row.
echo "draining"
calm=0
i=0
while [ $i -lt 360 ] && [ $calm -lt 2 ]; do
  tick $(( $(date +%s) - START ))
  sample
  last=$(tail -n 1 "$OUT.tsv")
  if awk -v e="$(echo "$last" | cut -f4)" -v d="$(echo "$last" | cut -f5)" -v r="$(echo "$last" | cut -f6)" -v v="$(echo "$last" | cut -f17)" \
    'BEGIN { exit !(e != "-" && e <= 0 && d != "-" && d <= 12 && (r == "-" || r <= 0) && v != "-" && v <= 12) }'; then calm=$((calm + 1)); else calm=0; fi
  i=$((i + 1))
  sleep 5
done
sleep 10 # a last flush

{
  echo "== $SCENARIO: rate=$RATE/s duration=${DURATION}s fraud=$FRAUD sinks=$SINKS strategy=$STRATEGY batch=$BATCH sent=$SENT"
  echo "engine decisions $(n 'sum(engine_decisions_total)') (suspicious $(n 'sum(engine_decisions_total{result="suspicious"})'))"
  echo "sink (surviving process counters): received decisions $(n 'sum(sink_rows_received_total{table="decisions"})') written $(n 'sum(sink_rows_written_total{table="decisions"})'); investigations received $(n 'sum(sink_rows_received_total{table="investigations"})') written $(n 'sum(sink_rows_written_total{table="investigations"})')"
  echo "flush errors $(n 'sum(sink_flush_errors_total)'), offset commit errors $(n 'sum(sink_offset_commit_errors_total)')"
} >"$OUT.txt"
status=0
scripts/sinkcheck.sh >>"$OUT.txt" 2>&1 || status=1
rm -f "$OUT.state" "$OUT.state2"
cat "$OUT.txt"
[ $status = 0 ] && echo "== $SCENARIO: OK" || echo "== $SCENARIO: FAILED"
exit $status
