# Shared by the test scripts. Needs docker, kind, kubectl and helm.
. "$(dirname "${BASH_SOURCE[0]}")/cluster.sh"
bind_cluster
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
  helm uninstall calcard --ignore-not-found >/dev/null
  wait_gone
  deploy --set replicaCount=0 "$@" >/dev/null
  # The chart cannot place PostgreSQL, and TEST-8 drains every worker; its data
  # is ephemeral here, so it is moved to the control plane before it is used.
  kubectl patch statefulset calcard-postgres --type merge -p '{"spec":{"template":{"spec":{"nodeSelector":{"node-role.kubernetes.io/control-plane":""},"tolerations":[{"key":"node-role.kubernetes.io/control-plane","effect":"NoSchedule"}]}}}}' >/dev/null
  kubectl rollout status statefulset/calcard-postgres --timeout=120s >/dev/null
  until kubectl get pod calcard-postgres-0 >/dev/null 2>&1; do sleep 0.3; done
  wait_postgres
}
startup_log() {
  for p in $(app_pods); do
    echo "--- $p restarts=$(kubectl get pod "$p" -o jsonpath='{.status.containerStatuses[0].restartCount}')"
    { kubectl logs "$p" --previous 2>/dev/null | sed 's/^/(previous) /' || true; kubectl logs "$p"; } |
      grep -av 'limits per replica' | grep -aiE 'advisory|schema|migrat|database|error|fatal|failed|listening|WARNING' | sed 's/\x1b\[[0-9;]*m//g' | cut -c1-330 | head -30 || true
  done
}

# with_load <seconds> <function>: runs the function while DAV traffic flows
# through the ingress, then prints what the clients saw.
with_load() {
  local out; out="$(mktemp)"
  client load -seconds "$1" > "$out" 2>&1 & local pid=$!
  until grep -q READY "$out"; do kill -0 "$pid" 2>/dev/null || { cat "$out"; return 1; }; sleep 0.2; done
  sleep 3
  "$2"
  wait "$pid" || true
  sed 's/^/  client: /' "$out"; rm -f "$out"
}
placement() { kubectl get pods -l "$SELECTOR" --no-headers -o custom-columns=N:.metadata.name,H:.spec.nodeName,S:.status.phase | awk '{print $2}' | sort | uniq -c | paste -sd' '; }
wait_ready() { kubectl rollout status deployment/calcard --timeout=180s | tail -1; }
sigkill_pod() { # pod: SIGKILL its process, as a crash or an OOM kill would
  local node id pid
  node=$(kubectl get pod "$1" -o jsonpath='{.spec.nodeName}')
  id=$(docker exec "$node" crictl ps -q --label io.kubernetes.pod.name="$1")
  pid=$(docker exec "$node" crictl inspect -o go-template --template '{{.info.pid}}' "$id")
  docker exec "$node" kill -9 "$pid"
}
# Not a proposed change, only a check of the cause of stalls and failures: keeps
# a stopping pod's listener open until the ingress has dropped the endpoint.
add_prestop() { kubectl patch deployment calcard --type strategic -p '{"spec":{"template":{"spec":{"containers":[{"name":"calcard","lifecycle":{"preStop":{"sleep":{"seconds":5}}}}]}}}}' >/dev/null; }
remove_prestop() { kubectl patch deployment calcard --type json -p '[{"op":"remove","path":"/spec/template/spec/containers/0/lifecycle"}]' >/dev/null; }
