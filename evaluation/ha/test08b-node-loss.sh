#!/usr/bin/env bash
# Beyond TEST-8: a worker running a replica vanishes without a drain, stays
# away for 70s and comes back.
. "$(dirname "$0")/lib.sh"
deploy >/dev/null; wait_ready; wait_ingress
node=$(kubectl get pods -l "$SELECTOR" --no-headers -o custom-columns=H:.spec.nodeName | head -1)
trap 'docker start "$node" >/dev/null' EXIT
lose_node() {
  say "replicas per node: $(placement); stopping $node"
  docker kill "$node" >/dev/null
  until [ "$(kubectl get node "$node" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')" != True ]; do sleep 0.5; done
  say "Kubernetes marked the node not ready"
  sleep 25
  say "ready replicas: $(kubectl get deployment calcard -o jsonpath='{.status.readyReplicas}')"
}
with_load 80 lose_node
