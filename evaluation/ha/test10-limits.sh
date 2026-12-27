#!/usr/bin/env bash
# TEST-10: admitted request rate at the default limits, and PostgreSQL sessions
# under load, at 3 replicas and at the 4 where the default pools pass
# max_connections.
. "$(dirname "$0")/lib.sh"
if [ -z "${SKIP_RATE:-}" ]; then
echo "== rate limits at their defaults"
deploy --set app.rateLimit.davRps=20,app.rateLimit.davBurst=100,app.rateLimit.authRps=5,app.rateLimit.authBurst=10 >/dev/null; wait_ready; wait_ingress
client limit -pods "$(pod_ips)" -seconds 10
fi
# One session, opened before the load: at 4 replicas a new one is refused.
sessions() {
  { sleep 6; for _ in $(seq 10); do
      echo "SELECT count(*)||' replicas: '||string_agg(n::text, '+' ORDER BY n DESC) FROM (SELECT client_addr, count(*) n FROM pg_stat_activity WHERE datname='app' AND client_addr IS NOT NULL GROUP BY 1) s;"
      sleep 1; done; } | sql -q | sort | uniq -c | sort -rn | sed 's/^/  samples, sessions per replica: /'
}
echo "max_connections=$(sql -c 'SHOW max_connections'), reserved=$(sql -c 'SHOW superuser_reserved_connections')"
for replicas in ${REPLICAS:-3 4}; do
  echo "== $replicas replicas under load"
  deploy --set replicaCount=$replicas >/dev/null; wait_ready
  out="$(mktemp)"; began=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  sessions > "$out.sessions" & sampler=$!
  client busy -pods "$(pod_ips)" -seconds 15 > "$out" 2>&1 & pid=$!
  wait $pid || true; wait $sampler || true; cat "$out.sessions" "$out"
  echo "refused by PostgreSQL: $(for p in $(app_pods); do kubectl logs "$p" --since-time="$began"; done | grep -ac 'too many clients\|remaining connection slots' || true)"
done
