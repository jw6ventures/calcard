#!/usr/bin/env bash
# TEST-7: lose one pod, then a second, while DAV traffic runs: first by a
# graceful delete, then by SIGKILL.
. "$(dirname "$0")/lib.sh"
deploy >/dev/null; wait_ready; wait_ingress
lose_two() {
  local victims; victims=$(app_pods | head -2)
  for pod in $victims; do
    say "$how $pod"
    if [ "$how" = delete ]; then kubectl delete pod "$pod" --wait=false >/dev/null; else sigkill_pod "$pod"; fi
    sleep 2
  done
  wait_ready; say "three replicas ready again"
}
for how in ${HOW:-delete sigkill}; do echo "== $how"; with_load 24 lose_two; done

# Not a proposed change, only a check of the cause: the same graceful delete
# with the listener kept open until the ingress has dropped the endpoint.
if [ -z "${HOW:-}" ] || [ "$HOW" = delete ]; then
  kubectl patch deployment calcard --type strategic -p '{"spec":{"template":{"spec":{"containers":[{"name":"calcard","lifecycle":{"preStop":{"sleep":{"seconds":5}}}}]}}}}' >/dev/null
  wait_ready; wait_ingress
  how=delete; echo "== delete, with a 5s preStop sleep patched in"; with_load 24 lose_two
  kubectl patch deployment calcard --type json -p '[{"op":"remove","path":"/spec/template/spec/containers/0/lifecycle"}]' >/dev/null; wait_ready
fi
