#!/usr/bin/env bash
# TEST-8: maintenance that drains each worker in turn, then a rollout restart.
#   PRESTOP=1       with a preStop sleep patched in
#   SKIP_RESTART=1  drains only
. "$(dirname "$0")/lib.sh"
deploy >/dev/null; wait_ready
if [ -n "${PRESTOP:-}" ]; then add_prestop; wait_ready; fi
wait_ingress
drain_each() {
  for node in $(kubectl get nodes -o name | grep worker); do
    say "replicas per node: $(placement); draining $node"
    kubectl drain "$node" --ignore-daemonsets --delete-emptydir-data --timeout=60s >/dev/null 2>&1
    wait_ready
    kubectl uncordon "$node" >/dev/null
  done
  say "replicas per node: $(placement)"
}
restart() { say "rollout restart"; kubectl rollout restart deployment/calcard >/dev/null; wait_ready; say "all ready"; }
trap 'kubectl uncordon $(kubectl get nodes -o name) >/dev/null; if [ -n "${PRESTOP:-}" ]; then remove_prestop; fi' EXIT
echo "== drain every worker in turn"; with_load "${DRAIN_SECONDS:-60}" drain_each
[ -n "${SKIP_RESTART:-}" ] || { echo "== rollout restart"; with_load 30 restart; }
