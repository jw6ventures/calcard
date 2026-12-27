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
# The pod's address can reach the API a moment after the pod reached PostgreSQL.
victim=
until [ -n "$victim" ]; do
  victim=$(kubectl get pods -l "$SELECTOR" --no-headers -o custom-columns=N:.metadata.name,H:.spec.nodeName,I:.status.podIP | awk -v ip="$holder" '$3==ip{print $1, $2}')
done
read -r pod node <<<"$victim"
id=$(docker exec "$node" crictl ps -q --label io.kubernetes.pod.name="$pod")
pid=$(docker exec "$node" crictl inspect -o go-template --template '{{.info.pid}}' "$id")
# Nothing may be scheduled until the migration is done: the kubelet otherwise
# restarts the victim in about a second, and it can win the lock back itself.
nodes=$(kubectl get nodes -o name); trap 'kubectl uncordon $nodes >/dev/null' EXIT
kubectl cordon $nodes >/dev/null
docker exec "$node" kill -9 "$pid"
kubectl delete pod "$pod" --force --grace-period=0 >/dev/null 2>&1
say "SIGKILLed $pod ($holder) mid-migration; version now $(sql -c "SELECT value FROM application WHERE key='version'")"
until [ "$(sql -c "SELECT value FROM application WHERE key='version'")" = 1.3.0 ]; do sleep 0.3; done
say "migration completed by a survivor; pods left: $(app_pods | paste -sd' ')"
startup_log
kubectl uncordon $nodes >/dev/null
kubectl rollout status deployment/calcard --timeout=180s | tail -1
say "rolled out"
check_upgraded
