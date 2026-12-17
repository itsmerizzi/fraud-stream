#!/bin/sh
# Steps the generator rate against REPLICAS engine replicas and prints one row per
# step: is lag flat or growing? Needs `make up`. Usage:
#   scripts/stress.sh REPLICAS "RATES" STEP_SECONDS GENERATORS
#   scripts/stress.sh 1 "50000 100000 200000 300000 400000" 120 4
# The ramp stops after the first rate the engine cannot sustain. Use a fresh
# topic (make down && make up) for every run, so lag from older runs does not leak in.
set -eu
REPLICAS=${1:-1}
RATES=${2:-"50000 100000 200000 300000 400000"}
STEP=${3:-120}
GENS=${4:-4}
PROM=http://localhost:9090/api/v1/query
LAG='sum(kafka_consumergroup_lag{consumergroup="fraud-engine",topic="transactions"})'

# q QUERY: first value of an instant query, empty when there is no data.
q() { curl -s --data-urlencode "query=$1" $PROM | sed -n 's/.*"value":\[[^,]*,"\([^"]*\)"\].*/\1/p'; }
num() { awk -v v="${1:-nan}" 'BEGIN { printf "%.0f", v }'; }

docker compose --profile engine up -d --scale engine="$REPLICAS" engine
sleep 25 # topic creation, join and assignment

printf 'replicas\ttarget/s\tproduced/s\tconsumed/s\tlag\tlag_growth/s\tp99_s\tverdict\n'
for rate in $RATES; do
  each=$((rate / GENS))
  i=1
  while [ $i -le "$GENS" ]; do
    docker compose --profile generator run -d --rm --name generator-$i generator \
      -rate=$each -duration=${STEP}s -seed=$i >/dev/null
    i=$((i + 1))
  done
  sleep $((STEP - 5)) # measure at the end of the step, before the generators stop
  produced=$(q 'sum(rate(generator_records_produced_total[30s]))')
  consumed=$(q 'sum(rate(engine_records_consumed_total[30s]))')
  lag=$(q "$LAG")
  before=$(q "$LAG offset 30s")
  p99=$(q 'histogram_quantile(0.99, sum by (le) (rate(engine_end_to_end_latency_seconds_bucket[30s])))')
  growth=$(awk -v a="${lag:-0}" -v b="${before:-0}" 'BEGIN { printf "%.0f", (a - b) / 30 }')
  # Sustainable: lag grows by less than 2% of what is being produced.
  verdict=$(awk -v g="$growth" -v p="${produced:-0}" 'BEGIN { print (g < 0.02 * p) ? "flat" : "GROWING" }')
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$REPLICAS" "$rate" "$(num "$produced")" "$(num "$consumed")" \
    "$(num "$lag")" "$growth" "${p99:-nan}" "$verdict"
  i=1
  while [ $i -le "$GENS" ]; do docker wait generator-$i >/dev/null 2>&1 || true; i=$((i + 1)); done
  [ "$verdict" = flat ] || break
  # let the engine drain before the next step
  for _ in 1 2 3 4 5 6; do
    [ "$(num "$(q "$LAG")")" -lt 1000 ] && break
    sleep 10
  done
done
