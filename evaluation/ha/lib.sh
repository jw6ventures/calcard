# Shared by the test scripts. Needs docker, kind, kubectl and helm.
set -euo pipefail
HA="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HA/../.." && pwd)"
CLUSTER="${CLUSTER:-calcard-ha}"
SELECTOR='app.kubernetes.io/name=calcard,!app.kubernetes.io/component'

now() { date -u +%H:%M:%S.%3N; }
say() { echo "[$(now)] $*"; }

# The bundled PostgreSQL pod carries the app's name and instance labels too, so
# app pods are the ones without a component label.
app_pods() { kubectl get pods -l "$SELECTOR" --no-headers -o custom-columns=N:.metadata.name; }
pod_ips() { kubectl get pods -l "$SELECTOR" --no-headers -o custom-columns=I:.status.podIP,R:'.status.conditions[?(@.type=="Ready")].status' | awk '$2=="True"{print $1}' | paste -sd,; }
sql() { kubectl exec -i calcard-postgres-0 -- psql -U postgres -d app -v ON_ERROR_STOP=1 -At "$@"; }
client() { kubectl exec ha-client -- /client "$@"; }

wait_postgres() {
  until kubectl exec calcard-postgres-0 -- psql -U postgres -h 127.0.0.1 -d app -c 'select 1' >/dev/null 2>&1; do sleep 0.5; done
}
wait_gone() {
  until [ -z "$(kubectl get pods -l app.kubernetes.io/name=calcard --no-headers 2>/dev/null)" ]; do sleep 0.5; done
}
wait_ingress() {
  until kubectl exec ha-client -- /client route >/dev/null 2>&1; do sleep 0.5; done
}
deploy() { helm upgrade --install calcard "$REPO/deploy/helm/calcard" -f "$HA/values.yaml" "$@"; }

# reset [helm args]: an empty database and no app pods.
reset() {
  helm uninstall calcard --ignore-not-found >/dev/null 2>&1 || true
  wait_gone
  deploy --set replicaCount=0 "$@" >/dev/null
  until kubectl get pod calcard-postgres-0 >/dev/null 2>&1; do sleep 0.3; done
  wait_postgres
}
startup_log() {
  for p in $(app_pods); do
    echo "--- $p restarts=$(kubectl get pod "$p" -o jsonpath='{.status.containerStatuses[0].restartCount}')"
    { kubectl logs "$p" --previous 2>/dev/null | sed 's/^/(previous) /'; kubectl logs "$p"; } |
      grep -aiE 'advisory|schema|migrat|database|error|fatal|failed|listening|WARNING' | sed 's/\x1b\[[0-9;]*m//g' | cut -c1-330 | head -30
  done
}
