# seed_previous: a v1.2.0 database, made by the v1.2.0 build, holding data.
seed_previous() {
  reset --set image.tag=v1.2.0
  kubectl scale deployment/calcard --replicas=1 >/dev/null
  kubectl rollout status deployment/calcard --timeout=180s | tail -1
  kubectl scale deployment/calcard --replicas=0 >/dev/null
  kubectl wait --for=delete pod -l "$SELECTOR" --timeout=60s >/dev/null 2>&1 || true
  sql -q -v events="${EVENTS:-60000}" -v contacts="${CONTACTS:-120000}" < "$HA/seed-v1.2.0.sql"
  say "seeded: version $(sql -c "SELECT value FROM application WHERE key='version'"), $(sql -c 'SELECT count(*) FROM events') events, $(sql -c 'SELECT count(*) FROM contacts') contacts"
}
schema_dump() { kubectl exec calcard-postgres-0 -- pg_dump -U postgres -d "$1" --schema-only --no-owner | grep -vE '^(--|\\|$)' ; }
# check_upgraded: version, row counts, and the schema against a fresh install.
check_upgraded() {
  echo "stored: $(sql -c "SELECT key||'='||left(value,24) FROM application ORDER BY key" | paste -sd' ')"
  echo "rows: $(sql -c 'SELECT count(*) FROM events') events, $(sql -c 'SELECT count(*) FROM contacts') contacts, $(sql -c 'SELECT count(*) FROM contacts WHERE octet_length(display_name)>1024') names over the limit, $(sql -c 'SELECT count(*) FROM pg_index WHERE NOT indisvalid') invalid indexes"
  kubectl exec calcard-postgres-0 -- psql -q -U postgres -c 'DROP DATABASE IF EXISTS fresh' -c 'CREATE DATABASE fresh' 2>/dev/null
  kubectl exec -i calcard-postgres-0 -- psql -q -U postgres -d fresh -v ON_ERROR_STOP=1 < "$REPO/db.sql" >/dev/null 2>&1
  if diff <(schema_dump app | sed 's/,$//' | sort) <(schema_dump fresh | sed 's/,$//' | sort); then echo "schema: identical to a fresh install"; else echo "schema: DIFFERS from a fresh install"; fi
}
