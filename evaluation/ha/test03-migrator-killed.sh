#!/usr/bin/env bash
# TEST-3: SIGKILL the replica that holds the startup lock while its migration
# is running, and see another one finish the work.
. "$(dirname "$0")/lib.sh"; . "$HA/upgrade-lib.sh"
seed_previous
deploy --set image.tag=eval-migfix >/dev/null
# Polled inside PostgreSQL so that the kill lands within the migration: the
# holder is the session with the startup lock while it runs a file's SQL.
holder=$(sql -q <<'SQL' | tail -1
SET client_min_messages = error;
CREATE TEMP TABLE found (addr text, query text);
DO $$
BEGIN
  FOR i IN 1..12000 LOOP
    PERFORM pg_stat_clear_snapshot();
    INSERT INTO found SELECT host(a.client_addr), a.query FROM pg_stat_activity a
      WHERE a.query LIKE '-- v1.3.0:%' AND a.state = 'active' AND a.xact_start < clock_timestamp() - interval '400 ms' LIMIT 1;
    EXIT WHEN FOUND;
    PERFORM pg_sleep(0.01);
  END LOOP;
END $$;
SELECT addr FROM found;
SQL
)
[ -n "$holder" ] || { echo "ABORT: the migration was never seen running"; exit 2; }
victim=$(kubectl get pods -l "$SELECTOR" -o wide --no-headers | awk -v ip="$holder" '$6==ip{print $1, $7}')
read -r pod node <<<"$victim"
id=$(docker exec "$node" crictl ps -q --label io.kubernetes.pod.name="$pod")
pid=$(docker exec "$node" crictl inspect -o go-template --template '{{.info.pid}}' "$id")
docker exec "$node" kill -9 "$pid"
say "SIGKILLed $pod ($holder) mid-migration; version now $(sql -c "SELECT value FROM application WHERE key='version'")"
kubectl rollout status deployment/calcard --timeout=180s | tail -1
say "rolled out"
startup_log
check_upgraded
