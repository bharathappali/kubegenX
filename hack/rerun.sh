#!/usr/bin/env bash
# Idempotent deploy + e2e + cleanup.
#   hack/rerun.sh --instance test
#   KUBEGENX_ALLOW_PROD=1 hack/rerun.sh          # wipes prod kube-gen-x
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"

VOLUME=""
NODE=""
INSTANCE=""
TAG=""
CONTROLLER_IMAGE=""
WORKER_IMAGE=""
CONVERTER_IMAGE=""

usage() {
  cat <<'EOF'
usage: hack/rerun.sh [options]

  --volume s3|node-local     Storage backend (default: s3)
  --node <worker>            Required for node-local
  --instance <id>            Parallel install (e.g. test → kube-gen-x-test).
                             Empty = prod namespace kube-gen-x.
  --controller-image <ref>   Override controller Deployment image
  --worker-image <ref>       Override KUBEGENX_WORKER_IMAGE
  --converter-image <ref>    Override KUBEGENX_CONVERTER_IMAGE
  --tag <ver>                Shorthand: set controller/converter/worker/tools to
                             ${REG}:*-${ver}
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --volume)
      VOLUME="${2:-}"
      [[ -n "$VOLUME" ]] || { echo "missing value for --volume" >&2; usage >&2; exit 1; }
      shift 2
      ;;
    --node)
      NODE="${2:-}"
      [[ -n "$NODE" ]] || { echo "missing value for --node" >&2; usage >&2; exit 1; }
      shift 2
      ;;
    --instance)
      INSTANCE="${2:-}"
      [[ -n "$INSTANCE" ]] || { echo "missing value for --instance" >&2; usage >&2; exit 1; }
      if [[ ! "$INSTANCE" =~ ^[a-z0-9]([a-z0-9-]*[a-z0-9])?$ ]]; then
        echo "instance must be a DNS label (lowercase letters, digits, hyphens)" >&2
        exit 1
      fi
      shift 2
      ;;
    --controller-image)
      CONTROLLER_IMAGE="${2:-}"
      [[ -n "$CONTROLLER_IMAGE" ]] || { echo "missing value for --controller-image" >&2; exit 1; }
      shift 2
      ;;
    --worker-image)
      WORKER_IMAGE="${2:-}"
      [[ -n "$WORKER_IMAGE" ]] || { echo "missing value for --worker-image" >&2; exit 1; }
      shift 2
      ;;
    --converter-image)
      CONVERTER_IMAGE="${2:-}"
      [[ -n "$CONVERTER_IMAGE" ]] || { echo "missing value for --converter-image" >&2; exit 1; }
      shift 2
      ;;
    --tag)
      TAG="${2:-}"
      [[ -n "$TAG" ]] || { echo "missing value for --tag" >&2; exit 1; }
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
  echo "rerun will wipe prod namespace ${NS} (undeploy, deploy --clean-on-start, e2e, then undeploy)"
  if [[ "${KUBEGENX_ALLOW_PROD:-}" != "1" ]]; then
    echo "refusing to wipe prod without KUBEGENX_ALLOW_PROD=1" >&2
    echo "for an isolated test run: hack/rerun.sh --instance test" >&2
    exit 1
  fi
else
  NS="kube-gen-x-${INSTANCE}"
  echo "rerun instance=${INSTANCE} ns=${NS}"
fi

undeploy_args=()
deploy_args=(--clean-on-start)
e2e_args=()
if [[ -n "$INSTANCE" ]]; then
  undeploy_args+=(--instance "$INSTANCE")
  deploy_args+=(--instance "$INSTANCE")
  e2e_args+=(--instance "$INSTANCE")
fi
if [[ -n "$VOLUME" ]]; then
  deploy_args+=(--volume "$VOLUME")
fi
if [[ -n "$NODE" ]]; then
  deploy_args+=(--node "$NODE")
fi
if [[ -n "$TAG" ]]; then
  deploy_args+=(--tag "$TAG")
fi
if [[ -n "$CONTROLLER_IMAGE" ]]; then
  deploy_args+=(--controller-image "$CONTROLLER_IMAGE")
fi
if [[ -n "$WORKER_IMAGE" ]]; then
  deploy_args+=(--worker-image "$WORKER_IMAGE")
fi
if [[ -n "$CONVERTER_IMAGE" ]]; then
  deploy_args+=(--converter-image "$CONVERTER_IMAGE")
fi

trap '"$ROOT/hack/undeploy.sh" "${undeploy_args[@]}"' EXIT
"$ROOT/hack/undeploy.sh" "${undeploy_args[@]}"
"$ROOT/hack/deploy.sh" "${deploy_args[@]}"
"$ROOT/hack/e2e.sh" "${e2e_args[@]}"
