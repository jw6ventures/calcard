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

# The same graceful delete with a preStop sleep.
if [ -z "${HOW:-}" ] || [ "$HOW" = delete ]; then
  add_prestop; wait_ready; wait_ingress
  how=delete; echo "== delete, with a 5s preStop sleep patched in"; with_load 24 lose_two
  remove_prestop; wait_ready
fi
