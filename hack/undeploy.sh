#!/usr/bin/env bash
# Remove only KubeGenX objects for one instance. Clears finalizers when a delete stalls.
# Uses the current oc context (or CONTEXT / --context if set). Do not hard-code a cluster.
#
#   hack/undeploy.sh                  # prod: kube-gen-x + PVs labeled instance=default (or unlabeled legacy)
#   hack/undeploy.sh --instance test  # only kube-gen-x-test + PVs labeled kubegenx.io/instance=test
set -euo pipefail
export KUBECONFIG="${KUBECONFIG:-$HOME/.kube/config}"
INSTANCE=""

usage() {
  echo "usage: hack/undeploy.sh [--instance <id>]"
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --instance)
      INSTANCE="${2:-}"
      [[ -n "$INSTANCE" ]] || { echo "missing value for --instance" >&2; usage >&2; exit 1; }
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "unknown argument: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

if [[ -z "$INSTANCE" ]]; then
  NS="kube-gen-x"
  INSTANCE_LABEL="default"
  CRB_NAME="kubegenx-controller-capacity"
  SCC_NAME="kubegenx-shared"
else
  NS="kube-gen-x-${INSTANCE}"
  INSTANCE_LABEL="$INSTANCE"
  CRB_NAME="kubegenx-controller-capacity-${INSTANCE}"
  SCC_NAME="kubegenx-shared-${INSTANCE}"
fi

if [[ -n "${CONTEXT:-}" ]]; then
  oc config use-context "$CONTEXT" >/dev/null
fi

echo "undeploying instance=${INSTANCE_LABEL} ns=${NS} from context: $(oc config current-context)"

strip_ns() {
  oc get cm,secret,svc,deploy,job,route,pvc,pod,sa,role,rolebinding -n "$NS" -l app.kubernetes.io/part-of=kubegenx -o name 2>/dev/null \
    | while read -r obj; do
        oc patch -n "$NS" "$obj" --type=json -p='[{"op":"remove","path":"/metadata/finalizers"}]' >/dev/null 2>&1 || true
      done
}

if oc get ns "$NS" >/dev/null 2>&1; then
  oc delete ns "$NS" --wait=false >/dev/null 2>&1 || true
  for _ in $(seq 1 30); do
    if ! oc get ns "$NS" >/dev/null 2>&1; then
      break
    fi
    strip_ns
    sleep 2
  done
  if oc get ns "$NS" >/dev/null 2>&1; then
    strip_ns
    oc delete ns "$NS" --wait=true --timeout=120s || true
  fi
fi

# Instance-scoped ClusterRoleBinding (never delete the shared ClusterRole).
if [[ "$INSTANCE_LABEL" != "default" ]]; then
  oc delete clusterrolebinding "$CRB_NAME" --ignore-not-found --wait=false >/dev/null 2>&1 || true
  oc delete scc "$SCC_NAME" --ignore-not-found --wait=false >/dev/null 2>&1 || true
fi

delete_pv() {
  local pv="$1"
  oc delete "$pv" --wait=false >/dev/null 2>&1 || true
  phase="$(oc get "$pv" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
  if [[ "$phase" == "Released" || "$phase" == "Failed" || -z "$phase" ]]; then
    oc patch "$pv" --type=json -p='[{"op":"remove","path":"/metadata/finalizers"}]' >/dev/null 2>&1 || true
  fi
  if oc get "$pv" >/dev/null 2>&1; then
    oc patch "$pv" --type=merge -p '{"metadata":{"finalizers":null}}' >/dev/null 2>&1 || true
    oc delete "$pv" --wait=true --timeout=60s >/dev/null 2>&1 || true
  fi
}

if [[ "$INSTANCE_LABEL" == "default" ]]; then
  # Prod: PVs labeled instance=default, plus legacy PVs that only have part-of=kubegenx
  # and are not claimed by another instance label.
  oc get pv -l app.kubernetes.io/part-of=kubegenx -o json 2>/dev/null \
    | python3 -c '
import json, sys
doc = json.load(sys.stdin)
for item in doc.get("items", []):
    labels = (item.get("metadata") or {}).get("labels") or {}
    inst = labels.get("kubegenx.io/instance", "default")
    if inst == "default":
        print(item["metadata"]["name"])
' | while read -r name; do
        [[ -n "$name" ]] || continue
        delete_pv "pv/${name}"
      done
else
  oc get pv -l "app.kubernetes.io/part-of=kubegenx,kubegenx.io/instance=${INSTANCE_LABEL}" -o name 2>/dev/null \
    | while read -r pv; do
        delete_pv "$pv"
      done
fi

echo "undeployed instance=${INSTANCE_LABEL}"
