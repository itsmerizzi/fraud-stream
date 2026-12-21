#!/bin/sh
# Phase 8 runs. Every scenario resets the stack (it wipes the broker and Postgres), starts 3 engine
# replicas, 1 investigator and SINKS sink replicas, and writes docs/results/phase-8-<name>.{tsv,txt}.
# Run it through make: CLUSTER=1 uses the 3-broker override (docker-compose.cluster.yml), CLUSTER=0 one broker.
#   scripts/cluster.sh throughput   rate ramp of the full pipeline; the name has the broker count     (a)
#   scripts/cluster.sh kill1        SIGKILL kafka-2 at KILL_AT s, start it again DOWN s later         (b)
#   scripts/cluster.sh kill2        SIGKILL kafka-2 and kafka-3 together, start them DOWN s later      (c)
# Knobs (environment): RATES (throughput steps, 20000 ... 80000), SINKS (sink replicas: 4 for throughput, 2 for the kill runs), STEP s (90), RATE tx/s (20000, kill runs),
# INVESTIGATORS (1 for throughput, 0 for the kill runs: at 80 calls/s per replica the investigators need far longer than a run to finish the suspicious decisions, and sinkcheck would compare unfinished work), DURATION s (kill runs: 150 for kill1, 180 for kill2), KILL_AT s (40), DOWN s (50 for kill1, 60 for kill2).
# Exit status is sinkcheck's (kill runs).
set -eu
export LC_ALL=C # awk prints decimal points, not commas
SCENARIO=${1:-throughput}
CLUSTER=${CLUSTER:-0}
BROKERS=1
[ "$CLUSTER" = 1 ] && BROKERS=3
PROM=http://localhost:9090/api/v1/query
RATE=${RATE:-20000}
KILL_AT=${KILL_AT:-40}
STEP=${STEP:-90}
RATES=${RATES:-"20000 30000 40000 50000 60000 80000"}
GENS=${GENS:-4}
case $SCENARIO in
  throughput) OUT=docs/results/phase-8-throughput-$BROKERS-broker; SINKS=${SINKS:-4}; INVESTIGATORS=${INVESTIGATORS:-1} ;;
  kill1) OUT=docs/results/phase-8-kill1; INVESTIGATORS=${INVESTIGATORS:-0}; SINKS=${SINKS:-2}; DURATION=${DURATION:-150}; DOWN=${DOWN:-50} ;;
  kill2) OUT=docs/results/phase-8-kill2; INVESTIGATORS=${INVESTIGATORS:-0}; SINKS=${SINKS:-2}; DURATION=${DURATION:-180}; DOWN=${DOWN:-60} ;;
  *) echo "unknown scenario $SCENARIO"; exit 2 ;;
esac
[ "$SCENARIO" = throughput ] || [ "$CLUSTER" = 1 ] || { echo "$SCENARIO needs CLUSTER=1"; exit 2; }

q() { curl -s --data-urlencode "query=$1" $PROM | sed -n 's/.*"value":\[[^,]*,"\([^"]*\)"\].*/\1/p'; }
# n QUERY: the value with 2 decimals, "-" when Prometheus has none.
n() { v=$(q "$1"); if [ -z "$v" ] || [ "$v" = NaN ]; then printf -- -; else awk -v v="$v" 'BEGIN { printf "%.2f", v }'; fi; }

PRODUCED='sum(rate(generator_records_produced_total[10s]))'
DECISIONS='sum(rate(engine_decisions_total[10s]))'
ROWS='sum(rate(sink_rows_written_total{table="decisions"}[10s]))'
ELAG='sum(kafka_consumergroup_lag{consumergroup="fraud-engine",topic="transactions"})'
SLAG='sum(kafka_consumergroup_lag{consumergroup="fraud-sink",topic="decisions"})'
ILAG='sum(kafka_consumergroup_lag{consumergroup="fraud-investigator",topic="decisions"})'
URP='sum(kafka_topic_partition_under_replicated_partition)'
BELOW='count(kafka_topic_partition_in_sync_replica < 2) or vector(0)'
BROKERS_UP='kafka_brokers'

start_stack() {
  docker compose --profile '*' down >/dev/null 2>&1
  docker rm -f $(seq -f 'generator-%g' 1 8) >/dev/null 2>&1 || true
  rm -f "$OUT".*
  docker compose up -d --wait
  docker compose --profile engine up -d --scale engine=3 engine
  [ "$INVESTIGATORS" -gt 0 ] && docker compose --profile investigator up -d --scale investigator="$INVESTIGATORS" riskapi investigator
  sleep 30 # compile, topic creation
  docker compose --profile sink up -d --scale sink="$SINKS" sink
  sleep 20 # compile, join and assignment
}

# drain: engine, investigator and sink lag back at the floor (12 on decisions: one commit marker per partition) twice in a row.
drain() {
  calm=0
  i=0
  while [ $i -lt ${1:-120} ] && [ $calm -lt 2 ]; do
    e=$(n "$ELAG"); s=$(n "$SLAG"); v=$(n "$ILAG")
    if awk -v e="$e" -v s="$s" -v v="$v" -v inv="$INVESTIGATORS" 'BEGIN { exit !(e != "-" && e <= 0 && s != "-" && s <= 12 && (v == "-" && inv == 0 || v != "-" && v <= 12)) }'; then calm=$((calm + 1)); else calm=0; fi
    i=$((i + 1))
    sleep 5
  done
}

if [ "$SCENARIO" = throughput ]; then
  start_stack
  echo "== throughput: $BROKERS broker(s), engine 3, investigator 1, sink $SINKS, steps $RATES, ${STEP}s each"
  printf 'brokers\ttarget/s\tproduced/s\tengine_decisions/s\tsink_rows/s\tengine_lag_growth/s\tsink_lag_growth/s\tengine_p99_s\tverdict\n' >"$OUT.tsv"
  for rate in $RATES; do
    each=$((rate / GENS))
    i=1
    while [ $i -le "$GENS" ]; do
      docker compose --profile generator run -d --rm --name generator-$i generator -rate=$each -duration=${STEP}s -seed=$i >/dev/null
      i=$((i + 1))
    done
    sleep $((STEP - 5)) # measure the last 30 s, before the generators stop
    # Lag averaged over 15 s (the sink lag is a sawtooth of batches), now and 30 s earlier.
    el=$(q "avg_over_time($ELAG[15s:5s])"); el0=$(q "avg_over_time($ELAG[15s:5s] offset 30s)"); sl=$(q "avg_over_time($SLAG[15s:5s])"); sl0=$(q "avg_over_time($SLAG[15s:5s] offset 30s)")
    eg=$(awk -v a="${el:-0}" -v b="${el0:-0}" 'BEGIN { printf "%.0f", (a - b) / 30 }')
    sg=$(awk -v a="${sl:-0}" -v b="${sl0:-0}" 'BEGIN { printf "%.0f", (a - b) / 30 }')
    p=$(q 'sum(rate(generator_records_produced_total[30s]))')
    d=$(q 'sum(rate(engine_decisions_total[30s]))')
    w=$(q 'sum(rate(sink_rows_written_total{table="decisions"}[30s]))')
    p99=$(q 'histogram_quantile(0.99, sum by (le) (rate(engine_end_to_end_latency_seconds_bucket[30s])))')
    # Sustainable: neither the engine lag nor the sink lag grows by more than 2% of what is produced.
    verdict=$(awk -v e="$eg" -v s="$sg" -v p="${p:-0}" 'BEGIN { print (e < 0.02 * p && s < 0.02 * p) ? "flat" : "GROWING" }')
    printf '%s\t%s\t%.0f\t%.0f\t%.0f\t%s\t%s\t%.2f\t%s\n' "$BROKERS" "$rate" "${p:-0}" "${d:-0}" "${w:-0}" "$eg" "$sg" "${p99:-0}" "$verdict" | tee -a "$OUT.tsv"
    i=1
    while [ $i -le "$GENS" ]; do docker wait generator-$i >/dev/null 2>&1 || true; i=$((i + 1)); done
    [ "$verdict" = flat ] || [ "$rate" = "${RATES%% *}" ] || break # the first step also warms up, so it never ends the ramp
    drain 24
  done
  docker compose --profile '*' down >/dev/null 2>&1
  exit 0
fi

# ---- kill1 and kill2: a fixed load with brokers killed in the middle ----
EVENTS=$OUT.events
START=0
now() { date +%s.%N; }
broker_id() { docker compose ps -aq "$1"; }
sample() {
  t=$(( $(date +%s) - START ))
  printf '%s' "$t" >>"$OUT.tsv"
  for expr in "$PRODUCED" "$DECISIONS" "$ROWS" "$ELAG" "$SLAG" "$URP" "$BELOW" "$BROKERS_UP"; do
    printf '\t%s' "$(n "$expr")" >>"$OUT.tsv"
  done
  printf '\n' >>"$OUT.tsv"
}
# watch_leaders SURVIVOR BROKER_ID: polls the topic metadata until no partition has the killed broker as leader.
watch_leaders() {
  k0=$(now)
  while :; do
    left=$(docker compose exec -T "$1" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 --describe 2>/dev/null | grep -c "Leader: $2\b" || true)
    echo "$(awk -v a="$(now)" -v b="$k0" 'BEGIN { printf "%.1f", a - b }') $left" >>"$OUT.leaders"
    [ "$left" = 0 ] && break
    [ "$(awk -v a="$(now)" -v b="$k0" 'BEGIN { print (a - b > 60) }')" = 1 ] && break
  done
}
kill_brokers() {
  echo "$(( $(date +%s) - START ))s: SIGKILL $*"
  echo "kill $(now) $*" >>"$EVENTS"
  ids=""
  for s in "$@"; do ids="$ids $(broker_id "$s")"; done
  docker kill $ids >/dev/null
}
start_brokers() {
  echo "$(( $(date +%s) - START ))s: start $*"
  echo "start $(now) $*" >>"$EVENTS"
  for s in "$@"; do docker start "$(broker_id "$s")" >/dev/null; done
}
tick() { # tick SECONDS
  [ "$1" -ge "$KILL_AT" ] && [ ! -f "$OUT.state" ] && {
    : >"$OUT.state"
    if [ "$SCENARIO" = kill1 ]; then
      kill_brokers kafka-2
      watch_leaders kafka 2 &
    else
      kill_brokers kafka-2 kafka-3
    fi
  }
  [ "$1" -ge $((KILL_AT + DOWN)) ] && [ ! -f "$OUT.state2" ] && {
    : >"$OUT.state2"
    if [ "$SCENARIO" = kill1 ]; then start_brokers kafka-2; else start_brokers kafka-2 kafka-3; fi
  }
  return 0
}

start_stack
echo "== $SCENARIO: rate=$RATE/s duration=${DURATION}s kill at ${KILL_AT}s, down ${DOWN}s"
printf 't\tproduced/s\tdecisions/s\tsink_rows/s\tengine_lag\tsink_lag\tunder_replicated\tbelow_min_isr\tbrokers\n' >"$OUT.tsv"
docker compose --profile generator run -d --name generator-1 generator -rate="$RATE" -duration="${DURATION}s" -fraud-ratio=0.005 -seed=1 >/dev/null
START=$(date +%s)
while [ "$(docker inspect -f '{{.State.Running}}' generator-1)" = true ]; do
  tick $(( $(date +%s) - START ))
  sample
  sleep 5
done
SENT=$(docker logs generator-1 2>&1 | sed -n 's/^summary: sent=\([0-9]*\) .*/\1/p')
docker logs generator-1 >"$OUT-generator.log" 2>&1
GENSUM=$(sed -n 's/^summary: //p' "$OUT-generator.log")
docker rm -f generator-1 >/dev/null
echo "generator: $GENSUM"

# What happened to the engines and sinks while the brokers were gone (an engine exits when ending a transaction fails).
{ docker compose --profile "*" ps -aq engine sink | xargs docker inspect -f "{{.Name}} state={{.State.Status}} exit={{.State.ExitCode}} restarts={{.RestartCount}}"; docker compose --profile engine logs engine 2>&1 | grep -E "fatal|error|Error|exit status" | grep -v "events/s" | sed "s/^[^|]*| [0-9/]* [0-9:]* //" | cut -c1-200 | sort | uniq -c | sort -rn | head -6; } >"$OUT.services"
docker compose --profile engine up -d --scale engine=3 engine >/dev/null 2>&1 || true
[ "$INVESTIGATORS" -gt 0 ] && docker compose --profile investigator up -d --scale investigator="$INVESTIGATORS" riskapi investigator >/dev/null 2>&1 || true
docker compose --profile sink up -d --scale sink="$SINKS" sink >/dev/null 2>&1 || true

echo "draining"
drain 120
for _ in 1 2 3 4 5 6; do # in-sync replicas back
  [ "$(n "$URP")" = 0.00 ] && break
  sample
  sleep 5
done
sample
sleep 10 # a last flush

{
  echo "== $SCENARIO: rate=$RATE/s duration=${DURATION}s kill_at=${KILL_AT}s down=${DOWN}s sent=$SENT"
  echo "generator summary: $GENSUM"
  echo "events (unix time):"; sed 's/^/  /' "$EVENTS"
  [ -f "$OUT.leaders" ] && echo "leader poll (seconds since the kill, partitions still led by the dead broker):" && sed 's/^/  /' "$OUT.leaders"
  echo "engines and sinks after the run (restarts by the supervisor, and the most frequent error lines of the engines):"; sed "s/^/  /" "$OUT.services"
  echo "engine decisions $(n 'sum(engine_decisions_total)')"
} >"$OUT.txt"
status=0
docker run --rm --network host -v "$PWD":/app -w /app -v fs-gomod:/go/pkg/mod -v fs-gobuild:/root/.cache/go-build golang:1.25-alpine go run ./cmd/verify -sent="$SENT" >>"$OUT.txt" 2>&1 || status=1
scripts/sinkcheck.sh >>"$OUT.txt" 2>&1 || status=1
rm -f "$OUT.state" "$OUT.state2" "$OUT.leaders" "$OUT.events" "$OUT.services"
cat "$OUT.txt"
[ $status = 0 ] && echo "== $SCENARIO: OK" || echo "== $SCENARIO: FAILED"
exit $status
