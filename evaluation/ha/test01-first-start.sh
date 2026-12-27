#!/usr/bin/env bash
# TEST-1: three replicas start together on an empty database, several times.
. "$(dirname "$0")/lib.sh"
for round in $(seq "${ROUNDS:-3}"); do
  say "round $round: empty database"
  reset
  kubectl scale deployment/calcard --replicas=3 >/dev/null
  kubectl rollout status deployment/calcard --timeout=180s | tail -1
  startup_log
  echo "stored: $(sql -c "SELECT key||'='||value FROM application ORDER BY key" | paste -sd' ')"
  echo "tables: $(sql -c "SELECT count(*) FROM information_schema.tables WHERE table_schema='public'")"
done
