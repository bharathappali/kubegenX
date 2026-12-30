#!/usr/bin/env python3
"""Checks the ROS CSV export of the e2e dataset (3x5, 1 GPU workload, 1 day, 15s).

  hack/check-ros-csv.py <base-url> <session-file> <work-dir>

The session file holds the session id, a namespace, and a workload of that
namespace, one per line. hack/e2e.sh writes it. Downloads go to the work dir,
which the caller removes. Any miss exits non-zero.
"""

import csv
import io
import json
import os
import re
import ssl
import subprocess
import sys
import tarfile
import urllib.error
import urllib.parse
import urllib.request

CONTAINER = (
    "report_period_start,report_period_end,interval_start,interval_end,container_name,pod,owner_name,owner_kind,"
    "workload,workload_type,namespace,image_name,node,resource_id,"
    "cpu_request_container_avg,cpu_request_container_sum,cpu_limit_container_avg,cpu_limit_container_sum,"
    "cpu_usage_container_avg,cpu_usage_container_min,cpu_usage_container_max,cpu_usage_container_sum,"
    "cpu_throttle_container_avg,cpu_throttle_container_max,cpu_throttle_container_min,cpu_throttle_container_sum,"
    "memory_request_container_avg,memory_request_container_sum,memory_limit_container_avg,memory_limit_container_sum,"
    "memory_usage_container_avg,memory_usage_container_min,memory_usage_container_max,memory_usage_container_sum,"
    "memory_rss_usage_container_avg,memory_rss_usage_container_min,memory_rss_usage_container_max,memory_rss_usage_container_sum,"
    "accelerator_model_name,accelerator_profile_name,"
    "accelerator_core_usage_percentage_min,accelerator_core_usage_percentage_max,accelerator_core_usage_percentage_avg,"
    "accelerator_memory_copy_percentage_min,accelerator_memory_copy_percentage_max,accelerator_memory_copy_percentage_avg,"
    "accelerator_frame_buffer_usage_min,accelerator_frame_buffer_usage_max,accelerator_frame_buffer_usage_avg"
)
NAMESPACE = (
    "report_period_start,report_period_end,interval_start,interval_end,namespace,"
    "cpu_request_namespace_sum,cpu_limit_namespace_sum,"
    "cpu_usage_namespace_avg,cpu_usage_namespace_max,cpu_usage_namespace_min,"
    "cpu_throttle_namespace_avg,cpu_throttle_namespace_max,cpu_throttle_namespace_min,"
    "memory_request_namespace_sum,memory_limit_namespace_sum,"
    "memory_usage_namespace_avg,memory_usage_namespace_max,memory_usage_namespace_min,"
    "memory_rss_usage_namespace_avg,memory_rss_usage_namespace_max,memory_rss_usage_namespace_min,"
    "namespace_running_pods_max,namespace_running_pods_avg,namespace_total_pods_max,namespace_total_pods_avg"
)
HEADERS = {"container": CONTAINER, "namespace": NAMESPACE}
NUMBER = re.compile(r"^(-?[0-9]+\.[0-9]{6})?$")
STAMP = re.compile(r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d \+0000 UTC$")
WINDOWS = 96

base, session_file, work = sys.argv[1:4]
base = base.rstrip("/")
sid, ns, wl = open(session_file).read().splitlines()[:3]
root = f"/api/v1/datasets/e2e/sessions/{urllib.parse.quote(sid, safe='')}/ros-csv"
ctx = ssl._create_unverified_context()


def get(query, path=root):
    url = base + path + "?" + urllib.parse.urlencode(query)
    try:
        with urllib.request.urlopen(url, context=ctx, timeout=180) as res:
            return res.status, res.headers, res.read()
    except urllib.error.HTTPError as err:
        return err.code, err.headers, err.read()


def table(raw, typ):
    text = raw.decode()
    assert "\r" not in text, "CR line endings"
    assert text.split("\n", 1)[0] == HEADERS[typ], text.split("\n", 1)[0]
    names = HEADERS[typ].split(",")
    rows = []
    # Everything before the first metric is text.
    texts = names.index("resource_id") + 1 if typ == "container" else names.index("namespace") + 1
    for i, rec in enumerate(csv.reader(io.StringIO(text))):
        assert len(rec) == len(names), (typ, i, len(rec))
        if i == 0:
            continue
        for v in rec[:4]:
            assert STAMP.match(v), (typ, i, v)
        for name, v in list(zip(names, rec))[texts:]:
            if name not in ("accelerator_model_name", "accelerator_profile_name"):
                assert NUMBER.match(v), (typ, i, name, v)
        rows.append(dict(zip(names, rec)))
    return rows


def download(typ, **query):
    code, headers, raw = get({"type": typ, **query})
    assert code == 200, (typ, query, code, raw[:300])
    assert headers["Content-Type"] == "text/csv; charset=utf-8", headers["Content-Type"]
    assert headers.get_filename() == f"ros-openshift-{typ}-202610.csv", headers["Content-Disposition"]
    return raw, table(raw, typ)


def check_dates(rows):
    first = rows[0]
    assert first["interval_start"] == "2026-10-05 00:00:01 +0000 UTC", first
    assert first["interval_end"] == "2026-10-05 00:15:00 +0000 UTC", first
    assert first["report_period_start"] == "2026-10-01 00:00:00 +0000 UTC", first
    assert first["report_period_end"] == "2026-11-01 00:00:00 +0000 UTC", first
    starts = [r["interval_start"] for r in rows]
    assert starts == sorted(starts), "windows are out of order"
    assert len(set(starts)) == WINDOWS, len(set(starts))


raw_ctr, ctrs = download("container")
check_dates(ctrs)
raw_ns, spaces = download("namespace")
check_dates(spaces)

assert len(spaces) == 3 * WINDOWS, len(spaces)
names = {r["namespace"] for r in spaces}
assert len(names) == 3 and {r["namespace"] for r in ctrs} == names, names
for r in spaces:
    for key in ("namespace_running_pods_max", "namespace_running_pods_avg", "namespace_total_pods_max", "namespace_total_pods_avg"):
        assert float(r[key]) > 0, r

kinds = {"deployment": "ReplicaSet", "statefulset": "StatefulSet"}
for r in ctrs:
    assert r["owner_kind"] == kinds[r["workload_type"]], r
    if r["owner_kind"] == "ReplicaSet":
        assert re.fullmatch(re.escape(r["workload"]) + r"-[a-z0-9]+", r["owner_name"]), r
    else:
        assert r["owner_name"] == r["workload"], r
    for key in ("container_name", "pod", "image_name", "node", "cpu_usage_container_avg", "memory_usage_container_avg"):
        assert r[key], (key, r)
    assert r["cpu_usage_container_sum"] == r["cpu_usage_container_avg"], r
assert any(r["owner_kind"] == "ReplicaSet" for r in ctrs), "no Deployment row"
assert any(r["accelerator_model_name"] for r in ctrs), "no GPU row"
print("ros csv ok", "container rows", len(ctrs), "namespace rows", len(spaces))

_, only = download("container", namespace=ns)
assert only and {r["namespace"] for r in only} == {ns}, ns
_, one = download("container", namespace=ns, workload=wl)
assert one and {r["workload"] for r in one} == {wl}, wl
_, part = download("namespace", start="2026-10-05T06:00:00Z", end="2026-10-05T07:00:00Z")
assert len(part) == 3 * 4 and part[0]["interval_start"] == "2026-10-05 06:00:01 +0000 UTC", part[0]
_, grouped = download("container", granularity="workload")
assert 0 < len(grouped) <= len(ctrs) and not any(r["pod"] for r in grouped), len(grouped)
for query in ({"type": "namespace", "workload": wl}, {"type": "node"}, {"end": "2026-10-07T00:00:00Z"}):
    code, _, body = get(query)
    assert code == 400 and json.loads(body).get("error"), (query, code, body)
print("ros csv filters ok")

for typ, rows in (("container", ctrs), ("namespace", spaces)):
    code, headers, body = get({"type": typ, "preview": "true"})
    assert code == 200 and headers["Content-Type"].startswith("application/json"), (code, headers["Content-Type"])
    doc = json.loads(body)
    assert ",".join(doc["header"]) == HEADERS[typ], doc["header"]
    assert doc["totalRows"] == len(rows) and doc["truncated"] is True and len(doc["rows"]) == 50, doc["totalRows"]
    assert doc["rows"] == [list(r.values()) for r in rows[:50]], "the preview differs from the file"
code, _, body = get({"type": "container"}, root + "/files")
assert code == 200, (code, body)
assert json.loads(body)["files"] == [{"name": "ros-openshift-container-202610.csv", "rows": len(ctrs)}], body
print("ros csv preview ok")

code, headers, body = get({"package": "targz", "cluster_id": "e2e-cluster"})
assert code == 200 and headers["Content-Type"] == "application/gzip", (code, headers["Content-Type"], body[:300])
assert headers.get_filename().endswith("-cost-mgmt.tar.gz"), headers["Content-Disposition"]
uploads = ["ros-openshift-container-202610.0.csv", "ros-openshift-namespace-202610.1.csv"]
with tarfile.open(fileobj=io.BytesIO(body), mode="r:gz") as tar:
    assert sorted(tar.getnames()) == sorted(uploads + ["manifest.json"]), tar.getnames()
    packed = {n: tar.extractfile(n).read() for n in tar.getnames()}
assert packed[uploads[0]] == raw_ctr and packed[uploads[1]] == raw_ns, "the archive differs from the plain CSVs"
manifest = json.loads(packed["manifest.json"])
assert manifest["resource_optimization_files"] == uploads and manifest["files"] == [], manifest
assert manifest["cluster_id"] == "e2e-cluster" and manifest["version"].startswith("kubegenx-"), manifest
assert manifest["start"] == "2026-10-05T00:00:00Z" and manifest["end"] == "2026-10-06T00:00:00Z", manifest
print("ros csv archive ok")

cli = [sys.executable, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts", "kubegenx"),
       "ros-csv", "--url", base, "--insecure", "--timeout", "180", "--dataset", "e2e", "--session", sid]
out = os.path.join(work, "container.csv")
subprocess.run([*cli, "--out", out], check=True)
assert open(out, "rb").read() == raw_ctr, "the CLI file differs from the endpoint"
piped = subprocess.run([*cli, "--type", "namespace", "--out", "-"], check=True, stdout=subprocess.PIPE).stdout
assert piped == raw_ns, "the CLI output differs from the endpoint"
bad = os.path.join(work, "bad.csv")
refused = subprocess.run([*cli, "--namespace", "no-such-namespace", "--out", bad], stderr=subprocess.PIPE, text=True)
assert refused.returncode != 0 and "HTTP 404" in refused.stderr, refused
assert os.listdir(work) == ["container.csv"], os.listdir(work)
print("ros csv cli ok")
