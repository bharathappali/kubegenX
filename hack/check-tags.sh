#!/usr/bin/env bash
# Fail if the default release tag disagrees across build, deploy, and controller fallbacks.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

fail=0
need() {
  local file="$1" pattern="$2"
  if ! grep -Eq "$pattern" "$file"; then
    echo "missing $pattern in $file" >&2
    fail=1
  fi
}
needf() {
  local file="$1" text="$2"
  if ! grep -Fq "$text" "$file"; then
    echo "missing $text in $file" >&2
    fail=1
  fi
}

ver="$(sed -n 's/^VERSION ?= //p' Makefile | head -1)"
if [[ -z "$ver" ]]; then
  echo "Makefile VERSION is empty" >&2
  exit 1
fi
echo "default tag ${ver}"

needf hack/images.sh "VER=\"\${VERSION:-${ver}}\""
need deploy/s3/manifests.yaml "kube-gen-x:controller-${ver}"
need deploy/s3/manifests.yaml "kube-gen-x:worker-${ver}"
need deploy/s3/manifests.yaml "kube-gen-x:converter-${ver}"
need deploy/node-local/manifests.yaml "kube-gen-x:controller-${ver}"
need deploy/node-local/manifests.yaml "kube-gen-x:worker-${ver}"
need deploy/node-local/manifests.yaml "kube-gen-x:converter-${ver}"
needf hack/deploy.sh "VERSION=\"\${VERSION:-${ver}}\""
needf hack/deploy.sh 'TOOLS_IMAGE="${REG}:tools-${TAG}"'
needf hack/deploy.sh 'TOOLS_IMAGE="${REG}:tools-${VERSION}"'
need controller/cmd/controller/main.go "kube-gen-x:worker-${ver}"
need controller/cmd/controller/main.go "kube-gen-x:converter-${ver}"

if grep -Eq 'v0\.1\.[0-3]|daycompact|aggtest' Makefile hack/images.sh hack/deploy.sh \
    deploy/s3/manifests.yaml deploy/node-local/manifests.yaml controller/cmd/controller/main.go; then
  echo "stale image tag still present in a default" >&2
  grep -En 'v0\.1\.[0-3]|daycompact|aggtest' Makefile hack/images.sh hack/deploy.sh \
    deploy/s3/manifests.yaml deploy/node-local/manifests.yaml controller/cmd/controller/main.go >&2 || true
  fail=1
fi

exit "$fail"
