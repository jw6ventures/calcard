#!/usr/bin/env bash
# TEST-2: three replicas start together with a migration pending.
#   IMAGE_TAG=eval         the evaluation build as it is
#   IMAGE_TAG=eval-migfix  the same binary with migrations v1.1.0 accepts
. "$(dirname "$0")/lib.sh"; . "$HA/upgrade-lib.sh"
tag="${IMAGE_TAG:-eval-migfix}"
seed_previous
say "starting 3 replicas of $tag"
began=$(date +%s)
deploy --set image.tag="$tag" >/dev/null
if kubectl rollout status deployment/calcard --timeout="${WAIT:-180s}" | tail -1; then
  say "all ready after $(($(date +%s) - began))s"
else
  say "NOT READY"; kubectl get pods -l "$SELECTOR"
fi
startup_log
check_upgraded
