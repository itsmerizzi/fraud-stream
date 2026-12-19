#!/bin/sh
# Phase 6 runs. Resets the stack (it wipes the broker), starts the engine, the risk service
# and the investigator replicas, sends a load, applies the events of the scenario, waits
# for the queue to drain and runs investcheck. One row every 5 s goes to
# docs/results/phase-6-<scenario>.tsv, the summary to docs/results/phase-6-<scenario>.txt.
#   scripts/investigate.sh steady    sustainable rate, nothing goes wrong            (a)
#   scripts/investigate.sh degrade   service latency x10 for a while, then recovers  (b)
#   scripts/investigate.sh failures  errors and timeouts the whole run              (c)
#   scripts/investigate.sh kill      SIGKILL investigator replicas, with a few errors (d)
# Knobs (environment): RATE tx/s (1000), DURATION s (180), FRAUD ratio (0.05), INVESTIGATORS (1; 2 for kill).
# Exit status is investcheck's.
set -eu
export LC_ALL=C # awk prints decimal points, not commas
SCENARIO=${1:-steady}
RATE=${RATE:-1000}
DURATION=${DURATION:-180}
FRAUD=${FRAUD:-0.05}
INVESTIGATORS=${INVESTIGATORS:-1}
[ "$SCENARIO" = kill ] && INVESTIGATORS=${INVESTIGATORS_KILL:-2}
OUT=docs/results/phase-6-$SCENARIO
PROM=http://localhost:9090/api/v1/query
RISK=http://localhost:8081/admin
GROUP=fraud-investigator

q() { curl -s --data-urlencode "query=$1" $PROM | sed -n 's/.*"value":\[[^,]*,"\([^"]*\)"\].*/\1/p'; }
# n QUERY: the value with 2 decimals, "-" when Prometheus has none.
n() { v=$(q "$1"); if [ -z "$v" ] || [ "$v" = NaN ]; then printf -- -; else awk -v v="$v" 'BEGIN { printf "%.2f", v }'; fi; }
risk() { curl -s -X POST "$RISK?$1" >/dev/null; echo "$(( $(date +%s) - START ))s: risk service $1"; }

START=0
sample() {
  t=$(( $(date +%s) - START ))
  printf '%s' "$t" >>"$OUT.tsv"
  for expr in \
    'sum(rate(generator_records_produced_total[15s]))' \
    'sum(rate(engine_records_consumed_total[15s]))' \
    'sum(kafka_consumergroup_lag{consumergroup="fraud-engine",topic="transactions"})' \
    'sum(rate(engine_decisions_total{result="suspicious"}[15s]))' \
    "sum(kafka_consumergroup_lag{consumergroup=\"$GROUP\",topic=\"decisions\"})" \
    "sum(kafka_consumergroup_lag{consumergroup=\"$GROUP\",topic=~\"investigations-retry-.*\"})" \
    'sum(investigator_inflight_calls)' \
    'sum(investigator_pending_records)' \
    'sum(investigator_paused_partitions)' \
    'sum(rate(investigator_calls_total{outcome="ok"}[15s]))' \
    'sum(rate(investigator_calls_total{outcome="500"}[15s]))' \
    'sum(rate(investigator_calls_total{outcome="timeout"}[15s]))' \
    'sum(rate(investigator_calls_total{outcome="429"}[15s]))' \
    'histogram_quantile(0.5, sum by (le) (rate(investigator_call_duration_seconds_bucket[15s])))' \
    'histogram_quantile(0.99, sum by (le) (rate(investigator_call_duration_seconds_bucket[15s])))' \
    'sum(rate(investigator_retries_total[15s]))' \
    'sum(investigator_dlq_total)' \
    'sum(investigator_results_total)' \
    'max(process_resident_memory_bytes{job="investigator"}) / 1048576' \
    'max(go_memstats_heap_inuse_bytes{job="investigator"}) / 1048576'; do
    printf '\t%s' "$(n "$expr")" >>"$OUT.tsv"
  done
  printf '\n' >>"$OUT.tsv"
}

# tick SECONDS: scenario events, called once per sample.
tick() {
  case "$SCENARIO:$1" in
    degrade:6[0-9]) [ -f "$OUT.state" ] || { : >"$OUT.state"; risk "latency=500ms&jitter=2s"; } ;;
    degrade:12[0-9]) if [ -f "$OUT.state" ] && [ ! -f "$OUT.state2" ]; then : >"$OUT.state2"; risk "latency=50ms&jitter=250ms"; fi ;;
    kill:4[0-9]) [ -f "$OUT.state" ] || { : >"$OUT.state"; kill_one 1; } ;;
    kill:8[0-9]) if [ -f "$OUT.state" ] && [ ! -f "$OUT.state2" ]; then : >"$OUT.state2"; kill_one 2; fi ;;
  esac
}
kill_one() {
  victim=$(docker compose --profile investigator ps -q investigator | sed -n "${1}p")
  echo "$(( $(date +%s) - START ))s: docker kill investigator replica ${victim%"${victim#????????????}"}"
  docker kill "$victim" >/dev/null
  (sleep 5; docker start "$victim" >/dev/null) &
}

docker compose --profile '*' down >/dev/null 2>&1
docker rm -f generator-1 >/dev/null 2>&1 || true
rm -f "$OUT.tsv" "$OUT.state" "$OUT.state2"
docker compose up -d --wait
echo "== $SCENARIO: rate=$RATE/s duration=${DURATION}s fraud=$FRAUD investigators=$INVESTIGATORS"
case "$SCENARIO" in
  failures) export RISKAPI_ERROR_RATE=${ERROR_RATE:-0.3} RISKAPI_TIMEOUT_RATE=${TIMEOUT_RATE:-0.1} ;;
  kill) export RISKAPI_ERROR_RATE=0.05 ;;
esac
docker compose --profile engine up -d engine
docker compose --profile investigator up -d --scale investigator="$INVESTIGATORS" riskapi investigator
sleep 40 # compile, topic creation, join and assignment
printf 't\tproduced/s\tengine_consumed/s\tengine_lag\tsuspicious/s\tinvestigator_lag\tretry_lag\tinflight\tpending\tpaused\tok/s\t500/s\ttimeout/s\t429/s\tp50_s\tp99_s\tretries/s\tdlq_total\tresults_total\trss_mb\theap_mb\n' >"$OUT.tsv"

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

# Drain: both groups' lag at 0 (including the retry topics) and nothing pending, twice in a row.
echo "draining"
calm=0
i=0
while [ $i -lt 240 ] && [ $calm -lt 2 ]; do
  tick $(( $(date +%s) - START ))
  sample
  last=$(tail -n 1 "$OUT.tsv")
  # kafka-exporter reports no series, or a small negative sum, for retry partitions that never got a
  # committed offset (kafka-consumer-groups shows lag 0 for the same partitions): <= 0 is drained.
  retry_lag=$(echo "$last" | cut -f7)
  # The decisions topic ends with a transaction commit marker per partition that a consumer never
  # sees, so the group's lag floor is 12 (one per partition), not 0.
  if awk -v l="$(echo "$last" | cut -f6)" 'BEGIN { exit !(l != "-" && l <= 12) }' && awk -v l="$retry_lag" 'BEGIN { exit !(l == "-" || l <= 0) }' &&[ "$(echo "$last" | cut -f9)" = 0.00 ]; then calm=$((calm + 1)); else calm=0; fi
  i=$((i + 1))
  sleep 5
done

{
  echo "== $SCENARIO: rate=$RATE/s duration=${DURATION}s fraud=$FRAUD investigators=$INVESTIGATORS sent=$SENT"
  echo "calls by outcome:"
  for o in ok 500 timeout 429 error; do echo "  $o $(n "sum(investigator_calls_total{outcome=\"$o\"})")"; done
  echo "retries by level:"
  for l in 1 2 3; do echo "  retry-$l $(n "sum(investigator_retries_total{level=\"$l\"})")"; done
  echo "dlq $(n 'sum(investigator_dlq_total)') results $(n 'sum(investigator_results_total)')"
  echo "engine suspicious decisions $(n 'sum(engine_decisions_total{result="suspicious"})')"
} >"$OUT.txt"
GO="docker run --rm --network host -v $PWD:/app -w /app -v fs-gomod:/go/pkg/mod -v fs-gobuild:/root/.cache/go-build golang:1.25-alpine go run"
status=0
$GO ./cmd/investcheck >>"$OUT.txt" 2>&1 || status=1
rm -f "$OUT.state" "$OUT.state2"
cat "$OUT.txt"
[ $status = 0 ] && echo "== $SCENARIO: OK" || echo "== $SCENARIO: FAILED"
exit $status
