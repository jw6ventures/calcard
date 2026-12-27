#!/usr/bin/env bash
# Checks the scripts' safety with stand-ins for docker, kind, kubectl and helm,
# so it needs no cluster: they act only on the evaluation cluster whatever the
# current context is, and a failed image build stops setup.sh.
set -euo pipefail
ha="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
work="$(mktemp -d)"
export CLUSTER="selftest-$$" CALLS="$work/calls"
trap 'rm -rf "$work" "$ha/.kubeconfig-$CLUSTER"' EXIT
mkdir "$work/bin"
cat > "$work/bin/stub" <<'STUB'
#!/usr/bin/env bash
name="$(basename "$0")"
echo "$name $*${HELM_KUBEAPISERVER:+ HELM_KUBEAPISERVER}${HELM_KUBECONTEXT:+ HELM_KUBECONTEXT}" >> "$CALLS"
case "$name $*" in
  "kind get clusters") [ -z "${EXISTS:-}" ] || echo "$CLUSTER" ;;
  "kind get kubeconfig"*) [ -n "${EXISTS:-}" ] && echo "for $CLUSTER" ;;
  "docker build"*) [ -z "${FAIL_BUILD:-}" ] || [[ "$*" != *"-t $FAIL_BUILD "* ]] ;;
  "kubectl"*" get pods "*) ;; # none: wait_gone returns
esac
STUB
chmod +x "$work/bin/stub"
for tool in docker kind kubectl helm; do ln -s stub "$work/bin/$tool"; done
export PATH="$work/bin:$PATH"
# The caller's own settings all point somewhere else.
export KUBECONFIG="$work/unrelated" HELM_KUBECONTEXT=unrelated HELM_KUBEAPISERVER=https://unrelated.invalid
echo unrelated > "$KUBECONFIG"

failures=0
check() { # description, command...
  local what="$1"; shift
  if "$@"; then echo "PASS  $what"; else echo "FAIL  $what"; failures=$((failures + 1)); fi
}
run() { : > "$CALLS"; status=0; timeout 60 "$@" > "$work/out" 2>&1 || status=$?; }
stopped() { [ "$status" != 0 ] && [ "$status" != 124 ]; }
called() { grep -qE "$1" "$CALLS"; }
not_called() { ! called "$1"; }
only_evaluation_cluster() { # at least one call, and each one bound
  called '^(kubectl|helm) ' && ! grep -E '^(kubectl|helm) ' "$CALLS" |
    grep -vE "^(kubectl --kubeconfig $ha/.kubeconfig-$CLUSTER --context|helm --kubeconfig $ha/.kubeconfig-$CLUSTER --kube-context) kind-$CLUSTER --namespace default " &&
    not_called HELM_KUBE
}
caller_untouched() { [ "$(cat "$KUBECONFIG")" = unrelated ]; }

for script in "$ha"/client.sh "$ha"/run-client.sh "$ha"/test*.sh; do
  EXISTS='' run "$script" spread
  check "$(basename "$script") stops without the cluster" stopped
  check "$(basename "$script") calls neither kubectl nor helm nor docker" not_called '^(kubectl|helm|docker) '
done

EXISTS=1 run bash -c ". '$ha/lib.sh'; reset"
check "reset succeeds" [ "$status" = 0 ]
check "reset uninstalls" called '^helm .* uninstall calcard'
check "reset reaches only the evaluation cluster" only_evaluation_cluster
EXISTS=1 run bash -c ". '$ha/lib.sh'; kubectl drain some-node"
check "drain reaches only the evaluation cluster" only_evaluation_cluster

# Unbound calls, as setup.sh would make if it skipped bind_cluster.
EXISTS=1 run bash -c ". '$ha/cluster.sh'; kubectl get pods"
check "kubectl refuses to run unbound" stopped
check "nothing ran unbound" not_called '^kubectl '

EXISTS=1 run "$ha/setup.sh"
check "setup succeeds when every build does" [ "$status" = 0 ]
check "setup loads the images" called '^kind load '
check "setup reaches only the evaluation cluster" only_evaluation_cluster
EXISTS='' run "$ha/setup.sh"
check "setup creates a missing cluster outside the caller's kubeconfig" called "^kind create cluster --name $CLUSTER .*--kubeconfig "
check "setup stops if the cluster is still missing" stopped
check "setup changes nothing then" not_called '^(kubectl|helm|docker) '

for image in calcard:eval calcard:v1.2.0 calcard-ha-client:test calcard:eval-migfix; do
  FAIL_BUILD="$image" EXISTS=1 run "$ha/setup.sh"
  check "setup stops when $image fails to build" stopped
  check "nothing is loaded or applied then" not_called '^(kind load|kubectl|helm) '
  [ "$image" = calcard:eval-migfix ] || check "eval-migfix is not built on an old $image" not_called 'docker build .*eval-migfix'
done
check "the caller's kubeconfig is unchanged" caller_untouched
[ "$failures" = 0 ] || { echo "$failures failed"; exit 1; }
