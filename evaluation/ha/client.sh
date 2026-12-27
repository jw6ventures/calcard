#!/usr/bin/env bash
# Rebuilds the test client and replaces its pod.
. "$(dirname "$0")/lib.sh"
docker build -q -t calcard-ha-client:test "$HA/client" >/dev/null
kind load docker-image --name "$CLUSTER" calcard-ha-client:test --nodes "$CLUSTER-control-plane" >/dev/null 2>&1
kubectl delete pod ha-client --ignore-not-found --wait >/dev/null
kubectl apply -f "$HA/oidc-mock.yaml" >/dev/null
kubectl wait --for=condition=ready pod/ha-client --timeout=60s
