#!/usr/bin/env bash
# Acceptance checks for the small 3x5, 1 GPU, 1 day dataset. Any miss fails the script.
#   hack/e2e.sh
#   hack/e2e.sh --instance test
#   KUBEGENX_INSTANCE=test hack/e2e.sh
set -euo pipefail
export KUBECONFIG="${KUBECONFIG:-$HOME/.kube/config}"
INSTANCE="${KUBEGENX_INSTANCE:-}"

usage() {
  echo "usage: hack/e2e.sh [--instance <id>]"
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --instance)
      INSTANCE="${2:-}"
      [[ -n "$INSTANCE" ]] || { echo "missing value for --instance" >&2; usage >&2; exit 1; }
      if [[ ! "$INSTANCE" =~ ^[a-z0-9]([a-z0-9-]*[a-z0-9])?$ ]]; then
        echo "instance must be a DNS label (lowercase letters, digits, hyphens)" >&2
        exit 1
      fi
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
else
  NS="kube-gen-x-${INSTANCE}"
fi
HOST="$(oc get route kubegenx -n "$NS" -o jsonpath='{.spec.host}')"
BASE="https://${HOST}"
CURL=(curl -kfsS --retry 5 --retry-delay 2 --retry-all-errors)

echo "route ${BASE} ns=${NS}"
"${CURL[@]}" "$BASE/" | grep -q KubeGenX
"${CURL[@]}" "$BASE/api/v1/health" | grep -q '"ok":true'

python3 - "$BASE" <<'PY'
import json, os, ssl, sys, urllib.request
base = sys.argv[1]
ctx = ssl._create_unverified_context()
spec = {
  "seed": 424242,
  "topology": {
    "mode": "NamespaceMatrix",
    "totalWorkloads": 15,
    "namespaces": {"count": 3, "distribution": "Uniform"},
    "workloadsPerNamespace": 5,
    "kinds": {"Deployment": 0.8, "StatefulSet": 0.2},
    "replicas": {
      "buckets": [{"range": [1, 3], "share": 70}, {"range": [4, 7], "share": 22}, {"range": [8, 10], "share": 8}],
      "statefulSetBuckets": [{"range": [1, 3], "share": 85}, {"range": [4, 7], "share": 15}],
    },
    "containersPerPod": {"1": 0.75, "2": 0.18, "3": 0.07},
  },
  "profiles": {
    "cpu": {"idle": 0.15, "low": 0.40, "medium": 0.30, "high": 0.15},
    "memory": {"low": 0.35, "medium": 0.45, "high": 0.20},
    "sizing": {"rightSized": 0.45, "over": 0.30, "under": 0.10, "noLimits": 0.10, "bestEffort": 0.05},
    "behaviours": {"steady": 0.30, "diurnal": 0.40, "bursty": 0.15, "batchOnOff": 0.10, "idleWindows": 0.05},
    "anomalies": {"throttleAggressive": 0.08, "memoryLeak": 0.03, "oomLoop": 0.01, "spikes": 0.10},
  },
  "gpu": {"enabled": True, "workloadRatio": 1/15, "labelProfile": "kruize", "migRatio": 0.3, "nodePools": ["p4d.24xlarge"]},
  "nodes": {"pools": [{"instanceType": "m7i.4xlarge", "weight": 1}], "maxPodsPerNode": 250},
  "time": {"step": "15s", "duration": "1d", "chunk": "6h", "epoch": "2026-10-05T00:00:00Z"},
  "features": ["cpu", "memory", "gpu", "ksm"],
  "workloadLabels": {
    "scope": "namespace",
    "keys": [
      {"key": "org_id", "values": [{"value": "acme-retail", "weight": 3}, {"value": "globex", "weight": 1}]},
      {"key": "cluster_id", "values": [{"value": "ocp-east-1", "weight": 2}, {"value": "ocp-west-2", "weight": 1}]},
    ],
    "carryOn": ["namespace", "ksm-pod", "ksm-container", "recorded", "cadvisor"],
  },
  "workers": {"count": 2, "cpu": "500m", "memory": "1Gi", "threads": 2},
  "workItem": {"workloadsPerItem": 1024},
}
def post(path, body):
    req = urllib.request.Request(base + path, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, context=ctx) as res:
        print(path, res.status)
        return json.load(res)
post("/api/v1/templates", {"name": "e2e", "spec": spec})
post("/api/v1/datasets", {"name": "e2e", "template": "e2e", "epoch": "2026-10-05T00:00:00Z", "workers": spec["workers"]})
PY

echo "waiting for generation"
ready=0
for _ in $(seq 1 180); do
  body="$("${CURL[@]}" "$BASE/api/v1/datasets/e2e/progress" || true)"
  phase="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1]).get("phase",""))' "$body" 2>/dev/null || true)"
  echo "phase=${phase}"
  if [[ "$phase" == "Ready" ]]; then ready=1; break; fi
  if [[ "$phase" == "Failed" ]]; then
    echo "$body"
    oc logs deployment/kubegenx-controller -n "$NS" --tail=80 || true
    oc get pods -n "$NS" -o wide || true
    exit 1
  fi
  sleep 10
done
[[ "$ready" == 1 ]]
python3 -c 'import json,sys; d=json.loads(sys.argv[1]); assert d.get("percent",0)==100' "$body"

"${CURL[@]}" "$BASE/api/v1/datasets/e2e/verify" >/tmp/kubegenx-verify.json
python3 - <<'PY'
import json
d=json.load(open("/tmp/kubegenx-verify.json"))
assert d["files"]==d["expected"] and d["files"]>0 and d["rows"]>0, d
print("verify", d)
PY

echo "waiting for worker jobs to leave"
gone=0
for _ in $(seq 1 30); do
  if ! oc get jobs -n "$NS" -l app.kubernetes.io/part-of=kubegenx -o name | grep -q workers; then
    gone=1
    break
  fi
  sleep 4
done
[[ "$gone" == 1 ]]

python3 - "$BASE" <<'PY'
import base64, json, os, socket, ssl, sys
from urllib.parse import urlparse
base = sys.argv[1]
u = urlparse(base)
path = "/api/v1/ws?topics=dataset:e2e"
key = base64.b64encode(os.urandom(16)).decode()
raw = socket.create_connection((u.hostname, 443), 20)
ss = ssl._create_unverified_context().wrap_socket(raw, server_hostname=u.hostname)
req = (
    f"GET {path} HTTP/1.1\r\nHost: {u.hostname}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
    f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n"
)
ss.sendall(req.encode())
buf = b""
while b"\r\n\r\n" not in buf:
    buf += ss.recv(4096)
head, rest = buf.split(b"\r\n\r\n", 1)
assert b"101" in head.split(b"\r\n", 1)[0], head
pending = rest
def take(n):
    global pending
    while len(pending) < n:
        pending += ss.recv(4096)
    out, pending = pending[:n], pending[n:]
    return out
hdr = take(2)
assert hdr, "no websocket frame"
ln = hdr[1] & 0x7F
if ln == 126:
    ln = int.from_bytes(take(2), "big")
payload = take(ln)
msg = json.loads(payload.decode())
assert msg.get("type") == "progress", msg
assert msg.get("kpi", {}).get("percent") == 100, msg
print("websocket", msg["phase"])
ss.close()
PY

used_before="$("${CURL[@]}" "$BASE/api/v1/storage")"
python3 -c 'import json,sys; d=json.loads(sys.argv[1]); assert any(x["name"]=="e2e" for x in d["datasets"]); assert d["usedBytes"]>0' "$used_before"

python3 - "$BASE" <<'PY'
import json, ssl, sys, urllib.error, urllib.parse, urllib.request
from datetime import datetime, timedelta, timezone
base = sys.argv[1]
ctx = ssl._create_unverified_context()

def request(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(base + path, data=data, method=method)
    if body is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, context=ctx) as res:
            raw = res.read()
            return res.status, json.loads(raw.decode()) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            payload = json.loads(raw.decode()) if raw else {}
        except json.JSONDecodeError:
            payload = {"error": raw.decode(errors="replace")}
        return exc.code, payload

code, created = request("POST", "/api/v1/exports", {
    "dataset": "e2e", "type": "generic", "anchor": "start",
    "time": "2026-10-05T00:00:00Z", "interval": "15m",
})
assert code == 201, (code, created)
sid = created.get("sessionId") or created.get("name")
assert sid, created
code, served = request("POST", f"/api/v1/exports/{sid}/serve", {})
assert code == 202, (code, served)

phase = ""
for _ in range(60):
    code, row = request("GET", f"/api/v1/exports/{sid}")
    phase = row.get("phase", "")
    print("generic", phase)
    if phase == "Serving":
        break
    if phase == "Failed":
        raise SystemExit(row)
    import time
    time.sleep(2)
assert phase == "Serving", phase

code, nspage = request("GET", f"/api/v1/datasets/e2e/sessions/{sid}/namespaces?page=1")
assert code == 200, (code, nspage)
names = nspage.get("namespaces") or []
assert len(names) == 3, nspage
ns = names[0]

code, wlpage = request("GET", f"/api/v1/datasets/e2e/sessions/{sid}/namespaces/{urllib.parse.quote(ns, safe='')}/workloads?page=1")
assert code == 200, (code, wlpage)
workloads = wlpage.get("workloads") or []
assert len(workloads) == 5, wlpage
wl = workloads[0]["name"]

q = urllib.parse.urlencode({"namespace": ns, "workload": wl, "page": 1})
code, results = request("GET", f"/api/v1/datasets/e2e/sessions/{sid}/results?{q}")
assert code == 200, (code, results)
items = results.get("items") or []
assert items, results
start0 = datetime(2026, 10, 5, tzinfo=timezone.utc)
need = ("cpuUsage", "cpuThrottle", "memoryUsage", "memoryRSS")
fields = ("min", "max", "avg", "sum", "unit")
for item in items:
    metrics = item.get("metrics") or {}
    for key in need:
        block = metrics.get(key)
        assert isinstance(block, dict), (key, item)
        for field in fields:
            assert field in block, (key, field, block)
    start = datetime.fromisoformat(item["start"].replace("Z", "+00:00"))
    end = datetime.fromisoformat(item["end"].replace("Z", "+00:00"))
    assert end - start == timedelta(minutes=15), item
assert datetime.fromisoformat(items[0]["start"].replace("Z", "+00:00")) == start0, items[0]
open("/tmp/kubegenx-session.txt", "w").write(sid + "\n" + ns + "\n" + wl + "\n")
print("generic ok", sid, ns, wl, "items", len(items))
PY

ROS_TMP="$(mktemp -d)"
trap 'rm -rf "$ROS_TMP"' EXIT
python3 "$(dirname "$0")/check-ros-csv.py" "$BASE" /tmp/kubegenx-session.txt "$ROS_TMP"

python3 - "$BASE" <<'PY'
import json, ssl, sys, urllib.error, urllib.request
base = sys.argv[1]
ctx = ssl._create_unverified_context()

def request(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(base + path, data=data, method=method)
    if body is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, context=ctx) as res:
            raw = res.read()
            return res.status, json.loads(raw.decode()) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            payload = json.loads(raw.decode()) if raw else {}
        except json.JSONDecodeError:
            payload = {"error": raw.decode(errors="replace")}
        return exc.code, payload

code, created = request("POST", "/api/v1/exports", {
    "dataset": "e2e", "type": "thanos", "anchor": "start", "time": "2026-10-05T00:00:00Z",
})
assert code == 201, (code, created)
assert created.get("name") == "e2e", created
code, row = request("GET", "/api/v1/exports/e2e")
assert code == 200, (code, row)
assert row.get("phase") == "Configured", row
code, served = request("POST", "/api/v1/exports/e2e/serve", {})
assert code == 202, (code, served)
print("raw thanos created", created, "serve", served)
PY

echo "waiting for thanos export"
url=""
for _ in $(seq 1 120); do
  body="$("${CURL[@]}" "$BASE/api/v1/exports/e2e" || true)"
  phase="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1]).get("phase",""))' "$body" 2>/dev/null || true)"
  echo "export=${phase}"
  if [[ "$phase" == "Serving" ]]; then
    url="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["url"])' "$body")"
    break
  fi
  if [[ "$phase" == "Failed" ]]; then
    echo "$body"
    oc logs deployment/kubegenx-controller -n "$NS" --tail=120 || true
    exit 1
  fi
  sleep 10
done
[[ -n "$url" ]]
echo "thanos ${url}"

python3 - "$BASE" "$url" <<'PY'
import datetime, json, ssl, sys, time, urllib.parse, urllib.request
base, thanos = sys.argv[1:]
ctx = ssl._create_unverified_context()

def get(url):
    last = None
    for _ in range(4):
        try:
            with urllib.request.urlopen(url, context=ctx, timeout=180) as res:
                return json.load(res)
        except urllib.error.HTTPError as exc:
            last = exc
            if exc.code not in (502, 503, 504):
                raise
            time.sleep(8)
    raise last

sid, ns, wl = open("/tmp/kubegenx-session.txt").read().splitlines()[:3]
assert sid and ns and wl

def prom(q, at=None):
    params = {"query": q}
    if at is not None:
        params["time"] = str(at)
    last = None
    for _ in range(60):
        url = thanos + "/api/v1/query?" + urllib.parse.urlencode(params)
        try:
            body = get(url)
        except Exception as exc:
            last = exc
            time.sleep(5)
            continue
        if body.get("status") == "success" and body["data"]["result"]:
            return body["data"]["result"]
        last = body
        time.sleep(5)
    raise SystemExit(f"empty query {q}: {last}")

start = int(datetime.datetime(2026, 10, 5, tzinfo=datetime.timezone.utc).timestamp())
# recording-rule trio
for metric in (
    "node_namespace_pod_container:container_cpu_usage_seconds_total:sum_irate",
    "node_namespace_pod_container:container_cpu_usage_seconds_total:sum_rate5m",
    "node_namespace_pod_container:container_cpu_usage_seconds_total:sum_rate",
):
    rows = prom(f'{metric}{{namespace="{ns}"}}', start + 60)
    assert rows, metric
same = prom(
    f'(node_namespace_pod_container:container_cpu_usage_seconds_total:sum_rate{{namespace="{ns}"}} == node_namespace_pod_container:container_cpu_usage_seconds_total:sum_rate5m{{namespace="{ns}"}})',
    start + 300,
)
assert same
# no-recording-rule raw rate plus metadata join
raw = prom(f'sum by (namespace,pod,container) (rate(container_cpu_usage_seconds_total{{namespace="{ns}",container!=""}}[5m]))', start + 300)
assert raw
meta = prom(f'namespace_workload_pod:kube_pod_owner:relabel{{namespace="{ns}",workload="{wl}"}} and on (namespace,pod) kube_pod_container_info{{namespace="{ns}"}}', start + 60)
assert meta
info = prom(f'kube_pod_info{{namespace="{ns}"}}', start + 60)
assert info
# DCGM for the GPU namespace: find a series, then confirm the GPU workload's namespace returns rows
gpu = prom('DCGM_FI_DEV_GPU_UTIL{job="nvidia-dcgm-exporter"}', start + 60)
assert gpu
gns = gpu[0]["metric"]["exported_namespace"]
assert prom(f'DCGM_FI_DEV_GPU_UTIL{{exported_namespace="{gns}",job="nvidia-dcgm-exporter"}}', start + 60)
assert prom(f'DCGM_FI_DEV_MEM_COPY_UTIL{{exported_namespace="{gns}"}}', start + 60)
assert prom(f'DCGM_FI_DEV_FB_USED{{exported_namespace="{gns}"}}', start + 60)
# shifted sample timestamp: step 1 is start+15s
q = urllib.parse.urlencode({
    "query": f'container_cpu_usage_seconds_total{{namespace="{ns}"}}',
    "start": str(start),
    "end": str(start + 45),
    "step": "15",
})
body = get(thanos + "/api/v1/query_range?" + q)
vals = body["data"]["result"][0]["values"]
ts = [int(v[0]) for v in vals]
assert start in ts and (start + 15) in ts, ts
print("thanos ok", ns, wl, "gpu_ns", gns)
PY

code="$(curl -k -s -o /tmp/kubegenx-del-export.txt -w '%{http_code}' -X DELETE "$BASE/api/v1/exports/e2e")"
[[ "$code" == "202" ]]

echo "waiting for raw thanos export to leave"
gone=0
for _ in $(seq 1 60); do
  gcode="$(curl -k -s -o /tmp/kubegenx-export-gone.txt -w '%{http_code}' "$BASE/api/v1/exports/e2e" || true)"
  if [[ "$gcode" == "404" ]]; then
    gone=1
    break
  fi
  sleep 2
done
[[ "$gone" == 1 ]]

python3 - "$BASE" <<'PY'
import json, ssl, sys, time, urllib.error, urllib.parse, urllib.request
base = sys.argv[1]
ctx = ssl._create_unverified_context()
sid, ns, wl = open("/tmp/kubegenx-session.txt").read().splitlines()[:3]

def request(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(base + path, data=data, method=method)
    if body is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, context=ctx) as res:
            raw = res.read()
            return res.status, json.loads(raw.decode()) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            payload = json.loads(raw.decode()) if raw else {}
        except json.JSONDecodeError:
            payload = {"error": raw.decode(errors="replace")}
        return exc.code, payload

code, created = request("POST", "/api/v1/exports", {
    "dataset": "e2e", "type": "thanos", "anchor": "start",
    "time": "2026-10-05T00:00:00Z", "interval": "15m",
})
assert code == 201, (code, created)
code, row = request("GET", "/api/v1/exports/e2e")
assert code == 200 and row.get("phase") == "Configured", row
code, served = request("POST", "/api/v1/exports/e2e/serve", {})
assert code == 202, (code, served)

url = ""
phase = ""
for _ in range(120):
    code, row = request("GET", "/api/v1/exports/e2e")
    phase = row.get("phase", "")
    print("agg-thanos", phase)
    if phase == "Serving":
        url = row.get("url") or ""
        break
    if phase == "Failed":
        raise SystemExit(row)
    time.sleep(10)
assert phase == "Serving" and url, row
origin = url.split("/graph", 1)[0]

def get(url):
    last = None
    for _ in range(4):
        try:
            with urllib.request.urlopen(url, context=ctx, timeout=180) as res:
                return json.load(res)
        except urllib.error.HTTPError as exc:
            last = exc
            if exc.code not in (502, 503, 504):
                raise
            time.sleep(8)
    raise last

def prom(q):
    last = None
    for _ in range(60):
        try:
            body = get(origin + "/api/v1/query?" + urllib.parse.urlencode({"query": q}))
        except Exception as exc:
            last = exc
            time.sleep(5)
            continue
        if body.get("status") == "success" and body["data"]["result"]:
            return body["data"]["result"]
        last = body
        time.sleep(5)
    raise SystemExit(f"empty query {q}: {last}")

cpu = prom(f'cpu_usage{{namespace="{ns}",stat="avg"}}')
assert cpu, "cpu_usage"
assert all(row["metric"].get("stat") == "avg" for row in cpu), cpu
mem = prom(f'memory_usage{{namespace="{ns}",stat="max"}}')
assert mem, "memory_usage"
assert all(row["metric"].get("stat") == "max" for row in mem), mem
nscpu = prom(f'namespace_cpu_usage{{namespace="{ns}"}}')
assert nscpu, "namespace_cpu_usage"
pods = prom("namespace_total_pods")
assert pods, "namespace_total_pods"
print("agg thanos ok", origin)
PY

code="$(curl -k -s -o /tmp/kubegenx-del-agg.txt -w '%{http_code}' -X DELETE "$BASE/api/v1/exports/e2e")"
[[ "$code" == "202" ]]

echo "waiting for aggregated thanos export to leave"
gone=0
for _ in $(seq 1 60); do
  gcode="$(curl -k -s -o /tmp/kubegenx-agg-gone.txt -w '%{http_code}' "$BASE/api/v1/exports/e2e" || true)"
  if [[ "$gcode" == "404" ]]; then
    gone=1
    break
  fi
  sleep 2
done
[[ "$gone" == 1 ]]

code="$(curl -k -s -o /tmp/kubegenx-del-parquet.txt -w '%{http_code}' -X DELETE "$BASE/api/v1/datasets/e2e/parquet")"
[[ "$code" == "409" ]]
grep -q KruizeSessionsDependOnParquet /tmp/kubegenx-del-parquet.txt

SID="$(head -1 /tmp/kubegenx-session.txt)"
code="$(curl -k -s -o /tmp/kubegenx-del-generic.txt -w '%{http_code}' -X DELETE "$BASE/api/v1/exports/${SID}")"
[[ "$code" == "202" ]]

echo "waiting for generic session to leave"
gone=0
for _ in $(seq 1 60); do
  gcode="$(curl -k -s -o /tmp/kubegenx-generic-gone.txt -w '%{http_code}' "$BASE/api/v1/exports/${SID}" || true)"
  if [[ "$gcode" == "404" ]]; then
    gone=1
    break
  fi
  sleep 2
done
[[ "$gone" == 1 ]]

code="$(curl -k -s -o /tmp/kubegenx-del-parquet2.txt -w '%{http_code}' -X DELETE "$BASE/api/v1/datasets/e2e/parquet")"
[[ "$code" == "200" ]]

code="$(curl -k -s -o /dev/null -w '%{http_code}' -X DELETE "$BASE/api/v1/datasets/e2e")"
[[ "$code" == "202" ]]

echo "waiting for dataset cleanup"
BEFORE_USED="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["usedBytes"])' "$used_before")"
dropped=0
for _ in $(seq 1 30); do
  body="$("${CURL[@]}" "$BASE/api/v1/storage")"
  if BEFORE_USED="$BEFORE_USED" BODY="$body" python3 - <<'PY'
import json, os, sys
d = json.loads(os.environ["BODY"])
names = [x["name"] for x in d.get("datasets") or []]
sys.exit(0 if "e2e" not in names and d["usedBytes"] < int(os.environ["BEFORE_USED"]) else 1)
PY
  then
    dropped=1
    break
  fi
  sleep 4
done
[[ "$dropped" == 1 ]]
echo "e2e passed"
