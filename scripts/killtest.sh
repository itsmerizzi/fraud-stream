#!/bin/sh
# Kill test: resets the stack, runs 3 engine replicas in MODE, sends COUNT transactions
# at RATE/s, SIGKILLs one replica twice during the load (and restarts it), waits for lag
# to reach zero and runs the verifier. Exit status is the verifier's: 0 = no duplicates
# and no missing decisions. Usage:
#   scripts/killtest.sh exactly-once|at-least-once [COUNT] [RATE]
#   scripts/killtest.sh exactly-once 5000000 50000
set -eu
MODE=${1:-exactly-once}
COUNT=${2:-5000000}
RATE=${3:-50000}
REPLICAS=3
GROUP=fraud-engine
KAFKA="docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:19092 --describe --group $GROUP"

# Fresh broker: topics, offsets and the transaction state start empty.
docker compose --profile '*' down >/dev/null 2>&1
docker compose up -d --wait
docker rm -f generator-1 >/dev/null 2>&1 || true

echo "== mode=$MODE count=$COUNT rate=$RATE/s replicas=$REPLICAS"
ENGINE_MODE=$MODE docker compose --profile engine up -d --scale engine=$REPLICAS engine
sleep 25 # topic creation, join and assignment
docker compose --profile generator run -d --name generator-1 generator -count="$COUNT" -rate="$RATE" -seed=1 >/dev/null
START=$(date +%s)

# kill_one N: SIGKILL the Nth replica, leave it dead for 5 s, start it again (same container, same transactional ID).
kill_one() {
  victim=$(docker compose --profile engine ps -q engine | sed -n "${1}p")
  echo "$(( $(date +%s) - START ))s: docker kill ${victim%"${victim#????????????}"}"
  docker kill "$victim" >/dev/null
  sleep 5
  docker start "$victim" >/dev/null
}
sleep 15
kill_one 1
sleep 25
kill_one 2

docker wait generator-1 >/dev/null
SENT=$(docker logs generator-1 2>&1 | sed -n 's/^summary: sent=\([0-9]*\) .*/\1/p')
docker rm -f generator-1 >/dev/null
echo "generator sent $SENT transactions"

echo "waiting for lag 0"
i=0
while [ $i -lt 60 ]; do
  lag=$($KAFKA 2>/dev/null | awk -v g=$GROUP '$1 == g && $2 == "transactions" { s += $6; n++ } END { if (n < 12) print "unknown"; else print s + 0 }')
  echo "lag $lag"
  [ "$lag" = 0 ] && break
  i=$((i + 1))
  sleep 5
done

docker compose --profile engine logs engine 2>&1 | grep -ci 'transaction aborted' | sed 's/^/aborted transactions in the logs: /' || true
GO="docker run --rm --network host -v $PWD:/app -w /app -v fs-gomod:/go/pkg/mod -v fs-gobuild:/root/.cache/go-build golang:1.25-alpine go run"
# Informational: decisions against a clean replay of the rules (false alarms and missed flags).
$GO ./cmd/statecheck || true
$GO ./cmd/verify -sent="$SENT" || { echo "== $MODE: FAILED (duplicates or missing decisions)"; exit 1; }
echo "== $MODE: OK"
