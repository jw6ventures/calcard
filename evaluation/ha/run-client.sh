#!/usr/bin/env bash
# TEST-4 (spread), TEST-5 (race), TEST-6 (revoke) on a fresh three-replica
# release: run-client.sh spread|race|revoke [-seconds n]
. "$(dirname "$0")/lib.sh"
scenario="$1"; shift
deploy >/dev/null
kubectl rollout status deployment/calcard --timeout=180s | tail -1
wait_ingress
kubectl get pods -l "$SELECTOR" -o wide --no-headers | awk '{print $1, $6, $7}'
began=$(date -u +%Y-%m-%dT%H:%M:%SZ)
say "$scenario"
client "$scenario" -pods "$(pod_ips)" "$@" && status=0 || status=$?
say "exit $status"
echo "ingress requests per replica:"
kubectl logs -n ingress-nginx deployment/ingress-nginx-controller --since-time="$began" | grep -oE '10\.244\.[0-9.]+:8080' | sort | uniq -c || true
echo "error lines in the replicas' logs:"
for p in $(app_pods); do kubectl logs "$p" --since-time="$began" | sed 's/\x1b\[[0-9;]*m//g' | grep -aE 'ERROR|FATAL|Error|panic' | cut -c1-240 | sort | uniq -c | sort -rn | head -5 || true; done
echo "PostgreSQL deadlocks: $(sql -c "SELECT deadlocks FROM pg_stat_database WHERE datname='app'")"
exit "$status"
