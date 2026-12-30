#!/usr/bin/env bash
# Install KubeGenX.
#   hack/deploy.sh                                      prod (kube-gen-x, S3)
#   hack/deploy.sh --instance test                      isolated test stack
#   hack/deploy.sh --volume node-local --node <worker>
# Existing datasets and exports are kept. Pass --clean-on-start to delete them.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
VOLUME="s3"
NODE=""
CLEAN=0
INSTANCE=""
CONTROLLER_IMAGE=""
WORKER_IMAGE=""
CONVERTER_IMAGE=""
TOOLS_IMAGE=""
REG="${REG:-quay.io/bharathappali/kube-gen-x}"
VERSION="${VERSION:-v0.1.4-devfixes}"

usage() {
  cat <<'EOF'
usage: hack/deploy.sh [options]

  --volume s3|node-local     Storage backend (default: s3)
  --node <worker>            Required for node-local
  --instance <id>            Parallel install (e.g. test → kube-gen-x-test).
                             Empty = prod namespace kube-gen-x.
  --controller-image <ref>   Override controller Deployment image
  --worker-image <ref>       Override KUBEGENX_WORKER_IMAGE
  --converter-image <ref>    Override KUBEGENX_CONVERTER_IMAGE
  --tag <ver>                Shorthand: set controller/converter/worker/tools to
                             ${REG}:*-${ver} (REG defaults to quay.io/bharathappali/kube-gen-x)
  --clean-on-start           Wipe datasets/exports on the data volume
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --clean-on-start) CLEAN=1; shift ;;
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
      CONTROLLER_IMAGE="${REG}:controller-${TAG}"
      WORKER_IMAGE="${REG}:worker-${TAG}"
      CONVERTER_IMAGE="${REG}:converter-${TAG}"
      TOOLS_IMAGE="${REG}:tools-${TAG}"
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

case "$VOLUME" in
  s3|node-local) ;;
  *)
    echo "volume must be s3 or node-local" >&2
    exit 1
    ;;
esac
if [[ "$VOLUME" == "node-local" && -z "$NODE" ]]; then
  echo "node-local requires --node <worker>" >&2
  exit 1
fi
if [[ "$VOLUME" == "s3" && -n "$NODE" ]]; then
  echo "--node is only used with --volume node-local" >&2
  exit 1
fi
if [[ -z "$TOOLS_IMAGE" ]]; then
  TOOLS_IMAGE="${REG}:tools-${VERSION}"
fi

export KUBECONFIG="${KUBECONFIG:-$HOME/.kube/config}"

# Instance → names. Empty instance = prod (unchanged defaults).
if [[ -z "$INSTANCE" ]]; then
  NS="kube-gen-x"
  INSTANCE_LABEL="default"
  PV_DATA="kubegenx-data"
  PV_STATE="kubegenx-state"
  S3_PREFIX="kubegenx2/"
  S3_HANDLE="kubegenx-data-6x4ft-2"
  CRB_NAME="kubegenx-controller-capacity"
  SCC_NAME="kubegenx-shared"
  DATA_PATH="/mnt/kubegenx"
  STATE_PATH="/mnt/kubegenx-state"
else
  NS="kube-gen-x-${INSTANCE}"
  INSTANCE_LABEL="$INSTANCE"
  PV_DATA="kubegenx-data-${INSTANCE}"
  PV_STATE="kubegenx-state-${INSTANCE}"
  S3_PREFIX="kubegenx-${INSTANCE}/"
  S3_HANDLE="kubegenx-data-${INSTANCE}-6x4ft"
  CRB_NAME="kubegenx-controller-capacity-${INSTANCE}"
  SCC_NAME="kubegenx-shared-${INSTANCE}"
  DATA_PATH="/mnt/kubegenx-${INSTANCE}"
  STATE_PATH="/mnt/kubegenx-state-${INSTANCE}"
fi

if [[ "$VOLUME" == "s3" ]]; then
  CTX="default/api-cluster-6x4ft-6x4ft-sandbox1763-opentlc-com:6443/kube:admin"
  oc config use-context "$CTX"
  oc get sc gp3-csi >/dev/null
fi

oc apply -f - <<EOF
apiVersion: v1
kind: Namespace
metadata:
  name: ${NS}
  labels:
    app.kubernetes.io/part-of: kubegenx
    kubegenx.io/instance: ${INSTANCE_LABEL}
    pod-security.kubernetes.io/enforce: restricted
EOF

UID_RANGE="$(oc get ns "$NS" -o jsonpath='{.metadata.annotations.openshift\.io/sa\.scc\.uid-range}')"
FS_RANGE="$(oc get ns "$NS" -o jsonpath='{.metadata.annotations.openshift\.io/sa\.scc\.supplemental-groups}')"
RUN_UID="${UID_RANGE%%/*}"
FS_GID="${FS_RANGE%%/*}"
if [[ -z "$RUN_UID" || -z "$FS_GID" ]]; then
  echo "namespace uid range missing" >&2
  exit 1
fi

if [[ "$VOLUME" == "s3" ]]; then
  BUCKET="${BUCKET:-}"
  if [[ -z "$BUCKET" ]]; then
    BUCKET="$(oc get pv s3-volume-pv -o jsonpath='{.spec.csi.volumeAttributes.bucketName}' 2>/dev/null || true)"
  fi
  if [[ -z "$BUCKET" ]]; then
    BUCKET="s3-bucket-6x4ft-for-rwx"
  fi

  if ! oc get pv "$PV_DATA" >/dev/null 2>&1; then
    oc apply -f - <<EOF
apiVersion: v1
kind: PersistentVolume
metadata:
  name: ${PV_DATA}
  labels:
    app.kubernetes.io/part-of: kubegenx
    kubegenx.io/instance: ${INSTANCE_LABEL}
spec:
  capacity:
    storage: 1500Gi
  accessModes: ["ReadWriteMany"]
  persistentVolumeReclaimPolicy: Retain
  storageClassName: ""
  mountOptions:
    - allow-delete
    - region us-east-2
    - prefix ${S3_PREFIX}
    - allow-other
    - file-mode 0666
    - dir-mode 0777
  csi:
    driver: s3.csi.aws.com
    volumeHandle: ${S3_HANDLE}
    volumeAttributes:
      bucketName: ${BUCKET}
      prefix: ${S3_PREFIX}
EOF
  fi

  oc apply -f - <<EOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: kubegenx-data
  namespace: ${NS}
  labels:
    app.kubernetes.io/part-of: kubegenx
    kubegenx.io/instance: ${INSTANCE_LABEL}
spec:
  accessModes: ["ReadWriteMany"]
  storageClassName: ""
  volumeName: ${PV_DATA}
  resources:
    requests:
      storage: 1500Gi
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: kubegenx-state
  namespace: ${NS}
  labels:
    app.kubernetes.io/part-of: kubegenx
    kubegenx.io/instance: ${INSTANCE_LABEL}
spec:
  accessModes: ["ReadWriteOnce"]
  storageClassName: gp3-csi
  resources:
    requests:
      storage: 10Gi
EOF
else
  if oc get pv "$PV_DATA" >/dev/null 2>&1; then
    driver="$(oc get pv "$PV_DATA" -o jsonpath='{.spec.csi.driver}' 2>/dev/null || true)"
    if [[ "$driver" == "s3.csi.aws.com" ]]; then
      echo "${PV_DATA} is an S3 volume on this cluster" >&2
      exit 1
    fi
  else
    echo "node-local: preparing ${DATA_PATH} and ${STATE_PATH} on ${NODE}"
    oc debug "node/${NODE}" -- chroot /host mkdir -p "$DATA_PATH" "$STATE_PATH"
    oc apply -f - <<EOF
apiVersion: v1
kind: PersistentVolume
metadata:
  name: ${PV_DATA}
  labels:
    app.kubernetes.io/part-of: kubegenx
    kubegenx.io/instance: ${INSTANCE_LABEL}
spec:
  capacity:
    storage: 300Gi
  accessModes: ["ReadWriteOnce"]
  persistentVolumeReclaimPolicy: Retain
  storageClassName: manual
  local:
    path: ${DATA_PATH}
  nodeAffinity:
    required:
      nodeSelectorTerms:
        - matchExpressions:
            - key: kubernetes.io/hostname
              operator: In
              values: ["${NODE}"]
---
apiVersion: v1
kind: PersistentVolume
metadata:
  name: ${PV_STATE}
  labels:
    app.kubernetes.io/part-of: kubegenx
    kubegenx.io/instance: ${INSTANCE_LABEL}
spec:
  capacity:
    storage: 10Gi
  accessModes: ["ReadWriteOnce"]
  persistentVolumeReclaimPolicy: Retain
  storageClassName: manual
  local:
    path: ${STATE_PATH}
  nodeAffinity:
    required:
      nodeSelectorTerms:
        - matchExpressions:
            - key: kubernetes.io/hostname
              operator: In
              values: ["${NODE}"]
EOF
  fi
  oc apply -f - <<EOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: kubegenx-data
  namespace: ${NS}
  labels:
    app.kubernetes.io/part-of: kubegenx
    kubegenx.io/instance: ${INSTANCE_LABEL}
spec:
  accessModes: ["ReadWriteOnce"]
  storageClassName: manual
  volumeName: ${PV_DATA}
  resources:
    requests:
      storage: 300Gi
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: kubegenx-state
  namespace: ${NS}
  labels:
    app.kubernetes.io/part-of: kubegenx
    kubegenx.io/instance: ${INSTANCE_LABEL}
spec:
  accessModes: ["ReadWriteOnce"]
  storageClassName: manual
  volumeName: ${PV_STATE}
  resources:
    requests:
      storage: 10Gi
EOF
fi

if [[ "$VOLUME" == "node-local" ]]; then
  MCS="$(oc get ns "$NS" -o jsonpath='{.metadata.annotations.openshift\.io/sa\.scc\.mcs}')"
  if [[ -z "$MCS" ]]; then
    echo "namespace selinux level missing" >&2
    exit 1
  fi
  echo "node-local: shared selinux level ${MCS} (scc ${SCC_NAME})"
  sed -e "s|__MCS_LEVEL__|${MCS}|" \
      -e "s|name: kubegenx-shared|name: ${SCC_NAME}|" \
      -e "s|system:serviceaccount:kube-gen-x:|system:serviceaccount:${NS}:|g" \
      "$ROOT/deploy/node-local/scc.yaml" | oc apply -f -
fi

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
cp -R "$ROOT/deploy/${VOLUME}/." "$TMP/"

# Prefer the test overlay when installing the named "test" instance on S3.
if [[ "$INSTANCE" == "test" && "$VOLUME" == "s3" && -f "$ROOT/deploy/overlays/test/kustomization.yaml" ]]; then
  # Overlay already targets kube-gen-x-test; still patch images/UID below on built YAML.
  oc kustomize "$ROOT/deploy/overlays/test" >"$TMP/manifests.yaml"
  # Drop kustomization so apply -k is not used; we apply the rendered file after patches.
  rm -f "$TMP/kustomization.yaml"
  RENDERED=1
else
  RENDERED=0
fi

python3 - "$TMP/manifests.yaml" "$RUN_UID" "$FS_GID" "$NODE" "$NS" "$CRB_NAME" "$INSTANCE_LABEL" \
  "$CONTROLLER_IMAGE" "$WORKER_IMAGE" "$CONVERTER_IMAGE" <<'PY'
import pathlib, sys, re

path, uid, gid, node, ns, crb, instance, ctrl, worker, conv = sys.argv[1:]
text = pathlib.Path(path).read_text()
text = text.replace("555000555", uid)
text = text.replace(f"fsGroup: {uid}", f"fsGroup: {gid}", 1)
if node:
    text = text.replace("kubegenx-node-name", node)

# Remap namespace from prod default to this instance's NS.
if ns != "kube-gen-x":
    text = text.replace("namespace: kube-gen-x", f"namespace: {ns}")
    text = text.replace("name: kube-gen-x\n", f"name: {ns}\n", 1)
    # ClusterRoleBinding must be unique per instance; ClusterRole stays shared.
    text = text.replace(
        "name: kubegenx-controller-capacity\n  labels:\n    app.kubernetes.io/part-of: kubegenx\nroleRef:",
        f"name: {crb}\n  labels:\n    app.kubernetes.io/part-of: kubegenx\n    kubegenx.io/instance: {instance}\nroleRef:",
        1,
    )
    # Only the Binding metadata name was rewritten above; ensure subject NS already updated.

# Instance label on namespaced objects that have part-of.
if instance and instance != "default":
    text = text.replace(
        "app.kubernetes.io/part-of: kubegenx\n",
        f"app.kubernetes.io/part-of: kubegenx\n    kubegenx.io/instance: {instance}\n",
    )
    # Avoid double-labeling the CRB we already labeled.
    text = text.replace(
        f"kubegenx.io/instance: {instance}\n    kubegenx.io/instance: {instance}\n",
        f"kubegenx.io/instance: {instance}\n",
    )

def set_image(env_name: str, image: str, blob: str) -> str:
    if not image:
        return blob
    return re.sub(
        rf"(- name: {env_name}\n\s+value: )(.+)",
        rf"\1{image}",
        blob,
        count=1,
    )

if ctrl:
    text = re.sub(
        r"(image: )quay\.io/bharathappali/kube-gen-x:controller-\S+",
        rf"\1{ctrl}",
        text,
        count=1,
    )
text = set_image("KUBEGENX_WORKER_IMAGE", worker, text)
text = set_image("KUBEGENX_CONVERTER_IMAGE", conv, text)

pathlib.Path(path).write_text(text)
PY

if [[ "$RENDERED" -eq 1 ]]; then
  oc apply -f "$TMP/manifests.yaml"
else
  oc apply -k "$TMP"
fi

oc rollout status deployment/kubegenx-controller -n "$NS" --timeout=600s

if [[ "$CLEAN" -eq 1 ]]; then
  echo "clean-on-start: removing /data/datasets and /data/exports"
  oc delete pod -n "$NS" kgx-wipe --ignore-not-found --wait=true --timeout=60s >/dev/null 2>&1 || true
  NODE_SELECTOR_YAML=""
  if [[ -n "$NODE" ]]; then
    NODE_SELECTOR_YAML="  nodeSelector:
    kubernetes.io/hostname: ${NODE}"
  fi
  oc apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: kgx-wipe
  namespace: ${NS}
  labels:
    app.kubernetes.io/part-of: kubegenx
    kubegenx.io/instance: ${INSTANCE_LABEL}
spec:
${NODE_SELECTOR_YAML}
  restartPolicy: Never
  securityContext:
    runAsNonRoot: true
    runAsUser: ${RUN_UID}
    fsGroup: ${FS_GID}
    seccompProfile:
      type: RuntimeDefault
  containers:
    - name: datasets
      image: ${TOOLS_IMAGE}
      imagePullPolicy: Always
      command: ["/tools", "rm", "/data/datasets"]
      securityContext:
        runAsNonRoot: true
        allowPrivilegeEscalation: false
        capabilities:
          drop: ["ALL"]
      volumeMounts:
        - name: data
          mountPath: /data
    - name: exports
      image: ${TOOLS_IMAGE}
      imagePullPolicy: Always
      command: ["/tools", "rm", "/data/exports"]
      securityContext:
        runAsNonRoot: true
        allowPrivilegeEscalation: false
        capabilities:
          drop: ["ALL"]
      volumeMounts:
        - name: data
          mountPath: /data
  volumes:
    - name: data
      persistentVolumeClaim:
        claimName: kubegenx-data
EOF
  if ! oc wait -n "$NS" --for=jsonpath='{.status.phase}'=Succeeded pod/kgx-wipe --timeout=300s; then
    oc logs -n "$NS" pod/kgx-wipe --all-containers || true
    exit 1
  fi
  oc delete pod -n "$NS" kgx-wipe --wait=false >/dev/null 2>&1 || true
else
  echo "keeping existing datasets and exports"
fi

HOST="$(oc get route kubegenx -n "$NS" -o jsonpath='{.spec.host}' 2>/dev/null || true)"
if [[ "$VOLUME" == "s3" ]]; then
  echo "deployed instance=${INSTANCE_LABEL} ns=${NS} volume=s3 pv=${PV_DATA} prefix=${S3_PREFIX} crb=${CRB_NAME} uid=${RUN_UID} fsgroup=${FS_GID} bucket=${BUCKET}"
else
  echo "deployed instance=${INSTANCE_LABEL} ns=${NS} volume=node-local node=${NODE} pv=${PV_DATA} path=${DATA_PATH} crb=${CRB_NAME} uid=${RUN_UID} fsgroup=${FS_GID}"
fi
if [[ -n "$HOST" ]]; then
  echo "ui: https://${HOST}"
fi
