#!/bin/sh
# Compares Postgres with Kafka after a run (sink lag must be 0 and the stack must be a fresh one):
#   rows in decisions        == distinct decision IDs in the topic
#   rows in investigations   == suspicious transactions that got a result (investcheck)
#   no transaction ID twice, no investigation without a suspicious decision.
# Exit status 1 on any difference.
set -eu
row=$(docker compose exec -T postgres psql -U fraud -d fraud -At -F ' ' -v ON_ERROR_STOP=1 <scripts/sinkcheck.sql)
set -- $row
drows=$1 ddistinct=$2 ddup=$3 irows=$4 idup=$5 iorphans=$6
GO="docker run --rm --network host -v $PWD:/app -w /app -v fs-gomod:/go/pkg/mod -v fs-gobuild:/root/.cache/go-build golang:1.25-alpine go run"
kafka=$($GO ./cmd/verify | sed -n 's/^decisions=[0-9]* distinct=\([0-9]*\) .*/\1/p')
results=$($GO ./cmd/investcheck | sed -n 's/^suspicious=[0-9]* with_result=\([0-9]*\) .* both=\([0-9]*\) .*/\1 \2/p')
kres=$(echo "$results" | awk '{ print $1 + $2 }')
echo "decisions:      postgres rows=$drows distinct=$ddistinct duplicated_ids=$ddup | kafka distinct=$kafka"
echo "investigations: postgres rows=$irows duplicated_ids=$idup orphans=$iorphans | kafka suspicious with result=$kres"
status=0
[ "$drows" = "$ddistinct" ] && [ "$ddup" = 0 ] && [ "$drows" = "$kafka" ] || status=1
[ "$idup" = 0 ] && [ "$iorphans" = 0 ] && [ "$irows" = "$kres" ] || status=1
[ $status = 0 ] && echo "sinkcheck: OK" || echo "sinkcheck: FAILED"
exit $status
