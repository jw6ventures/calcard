# Ties every kubectl and helm call to the evaluation's own kind cluster, so that
# the caller's kubeconfig and current context are never used or changed.
set -euo pipefail
HA="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HA/../.." && pwd)"
CLUSTER="${CLUSTER:-calcard-ha}"
NAMESPACE=default # the fixtures' addresses name it
CLUSTER_KUBECONFIG="$HA/.kubeconfig-$CLUSTER"

# Helm lets these override parts of the kubeconfig it is given.
unset "${!HELM_KUBE@}" HELM_NAMESPACE

# Until bind_cluster has run, BOUND is unset and both commands refuse to run. A
# later -n in the arguments still wins, for ingress-nginx.
unset BOUND
kubectl() { command kubectl --kubeconfig "${BOUND:?no evaluation cluster}" --context "kind-$CLUSTER" --namespace "$NAMESPACE" "$@"; }
helm() { command helm --kubeconfig "${BOUND:?no evaluation cluster}" --kube-context "kind-$CLUSTER" --namespace "$NAMESPACE" "$@"; }

# bind_cluster: asks kind for the named cluster's credentials, or stops.
bind_cluster() {
  rm -f "$CLUSTER_KUBECONFIG"
  if ! (umask 077; kind get kubeconfig --name "$CLUSTER" > "$CLUSTER_KUBECONFIG") || [ ! -s "$CLUSTER_KUBECONFIG" ]; then
    rm -f "$CLUSTER_KUBECONFIG"
    echo "ABORT: no kind cluster named $CLUSTER; run setup.sh first" >&2
    exit 1
  fi
  BOUND="$CLUSTER_KUBECONFIG"
}
