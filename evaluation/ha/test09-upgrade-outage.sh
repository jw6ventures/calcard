#!/usr/bin/env bash
# TEST-9: helm upgrade from v1.2.0 to the evaluation build with three replicas,
# migration included, while DAV traffic runs.
. "$(dirname "$0")/lib.sh"
reset --set image.tag=v1.2.0
kubectl scale deployment/calcard --replicas=1 >/dev/null; wait_ready # v1.2.0 creates its schema unlocked
kubectl scale deployment/calcard --replicas=3 >/dev/null; wait_ready; wait_ingress
upgrade() { say "helm upgrade"; deploy --set image.tag=eval-migfix >/dev/null; wait_ready; say "all ready"; }
with_load 35 upgrade
startup_log
echo "stored: $(sql -c "SELECT key||'='||left(value,24) FROM application ORDER BY key" | paste -sd' ')"
