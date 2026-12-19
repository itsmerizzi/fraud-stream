#!/bin/sh
# Runs the four phase 6 scenarios one after the other (about 35 minutes) and keeps going when one fails.
# Output of each goes to docs/results/phase-6-<scenario>.log.
cd "$(dirname "$0")/.." || exit 1
for s in steady degrade failures kill; do
  d=180
  [ "$s" = degrade ] && d=240
  DURATION=$d scripts/investigate.sh "$s" >"docs/results/phase-6-$s.log" 2>&1 || echo "$s: exit $?"
done
docker compose --profile '*' down >/dev/null 2>&1
echo finished
