#!/usr/bin/env bash
# Builds the images and a kind cluster with the evaluation's fixtures.
#   API_ADDRESS   address of the docker host when it is not this machine
. "$(dirname "$0")/cluster.sh"
work="$(mktemp -d)"; trap 'rm -rf "$work"' EXIT

# CI's one-node config plus three workers, so replicas can share or lose a node.
{ cat "$REPO/.github/kind-config.yaml"; printf '  - role: worker\n%.0s' 1 2 3
  if [ -n "${API_ADDRESS:-}" ]; then printf 'networking:\n  apiServerAddress: "%s"\n  apiServerPort: 6443\n' "$API_ADDRESS"; fi
} > "$work/kind.yaml"
kind get clusters | grep -qx "$CLUSTER" || kind create cluster --name "$CLUSTER" --config "$work/kind.yaml" --kubeconfig "$work/kubeconfig" --wait 180s
bind_cluster

# Cloned so that the build can stamp its version from .git: a worktree's .git is
# a pointer the build container cannot follow.
git clone -q --no-hardlinks "$REPO" "$work/eval"
git clone -q --no-hardlinks "$REPO" "$work/previous" && git -C "$work/previous" checkout -q v1.2.0
docker build -q -t calcard:eval "$work/eval" & builds=($!)
docker build -q -t calcard:v1.2.0 "$work/previous" & builds+=($!)
docker build -q -t calcard-ha-client:test "$HA/client" & builds+=($!)
# A bare "wait" hides a failed build, and an older image with the same tag would
# then be tested in its place.
failed=0
for build in "${builds[@]}"; do wait "$build" || failed=1; done
[ "$failed" = 0 ] || { echo "ABORT: an image build failed; nothing was loaded" >&2; exit 1; }
# TEST-2 and TEST-3 need migrations v1.1.0 accepts; see README.md. The app is
# the same binary: only the files' own version writes are removed.
docker build -q -t calcard:eval-migfix -f "$HA/migfix.Dockerfile" "$work/eval"
kind load docker-image --name "$CLUSTER" calcard:eval calcard:eval-migfix calcard:v1.2.0 calcard-ha-client:test

kubectl apply -n ingress-nginx -f https://raw.githubusercontent.com/kubernetes/ingress-nginx/controller-v1.12.1/deploy/static/provider/kind/deploy.yaml >/dev/null
kubectl rollout status -n ingress-nginx deployment/ingress-nginx-controller --timeout=300s
kubectl get secret calcard-tls >/dev/null 2>&1 || {
  openssl req -x509 -newkey rsa:2048 -nodes -days 30 -keyout "$work/tls.key" -out "$work/tls.crt" -subj /CN=calcard.local -addext subjectAltName=DNS:calcard.local 2>/dev/null
  kubectl create secret tls calcard-tls --cert="$work/tls.crt" --key="$work/tls.key"
}
kubectl delete pod ha-client --ignore-not-found >/dev/null
kubectl apply -f "$HA/oidc-mock.yaml"
kubectl rollout status deployment/oidc-mock --timeout=120s
kubectl wait --for=condition=ready pod/ha-client --timeout=60s
