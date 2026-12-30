# Implementation notes

These are the places v1 differs from `instruct/design.md` so the workload can run on the only reachable cluster (OpenShift 4.22, Mountpoint S3 CSI `s3.csi.aws.com` v2.8.0, EBS `gp3-csi` RWO).

## Volumes

- `kubegenx-data` is a static 1500Gi RWX PV on the existing S3 bucket, prefix `kubegenx2/` for prod, reclaim Retain. `deploy.sh` creates it. The controller never creates PVs or PVCs. The pre-existing `s3-volume-pvc` is not modified. A parallel instance uses prefix `kubegenx-<instance>/` (for example `kubegenx-test/`).
- Mountpoint cannot fcntl-lock, mmap, or rename in place. Controller SQLite (WAL) and temp files live on a second install-time 10Gi RWO PVC `kubegenx-state` (`gp3-csi`), mounted at `/var/lib/kubegenx`.
- TSDB blocks are written with Prometheus `BlockWriter` on an `emptyDir` (`/scratch`, `TMPDIR=/scratch`) and copied as complete files to `/data/exports/<dataset>/<export>/tsdb/<ULID>/`. Thanos store mounts that prefix read-only. Its index-header cache is an `emptyDir`.
- Startup still runs a flock self-test on `kubegenx-data`. When the lock or the directory create fails, the log records `scratchMode=always`. Export always uses the scratch path.
- Mount options add `allow-other`, `file-mode 0666`, and `dir-mode 0777` so the restricted-v2 UID can write through Mountpoint. `prefix kubegenx2/` isolates the prod PV from the bucket's other claim. Instance installs use `kubegenx-<instance>/`.
- Mountpoint rejects `O_TRUNC` on an object that already exists (`operation not permitted`). Deleting the PV does not delete the bucket prefix. `hack/deploy.sh --clean-on-start` runs a tools pod that removes `/data/datasets` and `/data/exports`. A plain `hack/deploy.sh` leaves those directories in place.

## Generation

- Sample values are an integer Philox kernel shared by the Go tests and the Rust worker. Counters are a running sum of that kernel, so chunk files stitch exactly and a `life_seq` change resets the counter. The design's float AR water-fill and `chunk_offsets.parquet` are not written; Kruize and the TSDB writer read the cumulative Parquet columns directly.
- GPU workloads are `round(ratio * n)` with a minimum of 1 when the template enables GPUs. The e2e ratio `1/15` yields one GPU workload.
- Plan topology is `datasets/<name>/plan/generation.json` (plus `manifest.json`). Workers do not read plan Parquet tables.
- Kruize session aggregation is in-process Go over `parquet-go`, not DuckDB. That keeps the controller image static and multi-arch.

## Runtime

- Lease TTL is 10 minutes. Heartbeats every 15 seconds extend every item leased to that worker. The design's 60 second TTL requeued slow items on this cluster.
- Before Serving, day-bucket Jobs vertically compact TSDB blocks in parallel (`--compact.enable-vertical-compaction`, `--min-time`/`--max-time` per UTC day). On `node-local`, a final Job then does leveled compaction in place. On `s3`, the final full re-stage is skipped (emptyDir ephemeral disk is too small for the whole tree; day vertical compact is enough). `KUBEGENX_VOLUME=s3` stages each day onto an `emptyDir` (Mountpoint cannot rename). Export status exposes `compactStage` / `compactDone` / `compactTotal` / `compactMessage` for the UI. A `.kubegenx-compacted` marker skips a second compact when Thanos is recreated. Serve on a Failed thanos export with complete blocks retries compact+serve without rebuilding TSDB.
- Store and query are separate Deployments. Combined budget stays near 2 CPU / 30Gi: store `1`/`10Gi` request and `1500m`/`22Gi` limit; query `250m`/`2Gi` request and `500m`/`8Gi` limit. Store caps series concurrency at 4; query caps concurrent queries at 6. Upstream image `quay.io/thanos/thanos:v0.42.4`. `v0.39.2` exits on this kernel during query startup (`lfstack.push invalid packing`). `v0.42` rejects `--query.auto-downsampling=false`; the export has only raw blocks, so the default does not change the results.
- If the store Deployment is deleted while the export stays `Serving`, reconcile recreates compact (if needed) + store + query without touching the data PVC.
- Cleanup of dataset and export files is `os.RemoveAll` in the controller. The `tools` image is still built and published for `rm`, `du`, and `selftest`.
- The controller Route sets `haproxy.router.openshift.io/timeout=180s`. A Kruize results page reads the dataset Parquet through Mountpoint, and the default 30s router timeout returns 504 before that read finishes.
- Worker and controller container user IDs are the namespace SCC range injected at deploy time. Images themselves are built as uid 65532.

## Aggregation API

The old `/api/v1/datasets/{ds}/exporters/kruize/sessions` routes are gone. A session is a `generic` export: `POST /api/v1/exports` with `type=generic` and an `interval`, then `POST /api/v1/exports/{sessionId}/serve`. While that export is `Serving`, the controller answers:

- `GET /api/v1/datasets/{ds}/sessions/{id}/namespaces`
- `GET /api/v1/datasets/{ds}/sessions/{id}/namespaces/{ns}/workloads`
- `GET /api/v1/datasets/{ds}/sessions/{id}/results`

`DELETE /api/v1/datasets/{ds}/parquet` still returns `409` `KruizeSessionsDependOnParquet` while a live session needs the samples. The guard now treats a `generic` export that still exists and is inside its 24-hour life as that live session. The legacy `sessions` table is unchanged and is still consulted.

## Dev-fixes v1

- Default image tag is `v0.1.4-devfixes` in the Makefile, `hack/images.sh`, both deploy manifests, the wipe-pod tools image, and the controller image fallbacks. `hack/check-tags.sh` fails if those defaults disagree. `hack/deploy.sh --tag` also sets the tools image.
- The worker image is a multi-stage build. `docker/worker.Dockerfile` installs `protoc`, cross-compiles a musl static binary for the target arch with `cargo-zigbuild` on the builder's native architecture, and copies it into distroless. It does not copy `bin/worker-*`. Native `linux/amd64` rustc under qemu on an arm64 builder segfaulted, so the image does not emulate the Rust compile.
- `make images`, `make push`, and `hack/images.sh` build and push controller, converter, worker, and tools. `SKIP_PUSH=1` still builds without publishing.
- `hack/e2e.sh` accepts `--instance` and exercises generic sessions, raw Thanos, aggregated Thanos, and the parquet delete guard.
- `hack/rerun.sh` accepts the same deploy flags and passes `--instance` through undeploy, deploy, e2e, and the cleanup trap. A rerun with no instance prints that it will wipe prod `kube-gen-x` and refuses unless `KUBEGENX_ALLOW_PROD=1`.
