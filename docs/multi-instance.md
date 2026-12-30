# Multiple KubeGenX instances

You can run more than one KubeGenX stack on the same OpenShift cluster. Each instance gets its own namespace, S3 prefix (or node-local path), PersistentVolume, and ClusterRoleBinding. The existing `kube-gen-x` install is left alone when you deploy with `--instance`.

| | Prod (default) | Test (`--instance test`) |
|--|--|--|
| Namespace | `kube-gen-x` | `kube-gen-x-test` |
| S3 prefix | `kubegenx2/` | `kubegenx-test/` |
| Cluster PV | `kubegenx-data` | `kubegenx-data-test` |
| PVC claims (in NS) | `kubegenx-data`, `kubegenx-state` | same names (namespaced) |
| ClusterRoleBinding | `kubegenx-controller-capacity` | `kubegenx-controller-capacity-test` |
| Shared ClusterRole | `kubegenx-controller-capacity` | same (read-only) |

PVC **claim** names stay `kubegenx-data` / `kubegenx-state` inside every namespace so the controller does not need config changes.

## Build images for a test stack

```bash
make images VERSION=v0.1.4-devfixes
# or: hack/images.sh with VERSION=v0.1.4-devfixes
```

`make images`, `make push`, and `hack/images.sh` all build and push controller, converter, worker, and tools. Set `SKIP_PUSH=1` to build without publishing.

## Deploy an isolated test instance (S3)

```bash
hack/deploy.sh --instance test --volume s3 \
  --controller-image quay.io/bharathappali/kube-gen-x:controller-v0.1.4-devfixes \
  --converter-image quay.io/bharathappali/kube-gen-x:converter-v0.1.4-devfixes \
  --worker-image quay.io/bharathappali/kube-gen-x:worker-v0.1.4-devfixes
```

Shorthand when the component tags share a version:

```bash
hack/deploy.sh --instance test --tag v0.1.4-devfixes
```

Makefile:

```bash
make deploy-test TAG=v0.1.4-devfixes
make rerun-test TAG=v0.1.4-devfixes
```

`--clean-on-start` wipes only that instance’s data volume prefix.

## Open the test UI

```bash
oc get route kubegenx -n kube-gen-x-test
# https://kubegenx-kube-gen-x-test.apps.<cluster>/
```

Confirm prod is untouched:

```bash
oc -n kube-gen-x get po,deploy
oc -n kube-gen-x-test get po,deploy,pvc,route
# data PVC should bind volumeName kubegenx-data-test
```

## Tear down only the test instance

```bash
hack/undeploy.sh --instance test
# or: make undeploy-test
```

This deletes `kube-gen-x-test`, ClusterRoleBinding `kubegenx-controller-capacity-test`, and PVs labeled `kubegenx.io/instance=test`. It does **not** delete prod PVs or the shared ClusterRole.

`hack/undeploy.sh` with no flags still targets prod (`kube-gen-x`) and only PVs labeled `kubegenx.io/instance=default` (or unlabeled legacy prod PVs).

## Any instance id

`--instance` accepts any DNS label, not only `test`:

```bash
hack/deploy.sh --instance staging --tag v0.1.4-devfixes
# → namespace kube-gen-x-staging, PV kubegenx-data-staging, prefix kubegenx-staging/
```

For S3, the named `test` instance also uses the kustomize overlay at [`deploy/overlays/test`](../deploy/overlays/test). Other instance ids are patched at deploy time from `deploy/s3` (or `deploy/node-local`).

## Node-local

```bash
hack/deploy.sh --instance test --volume node-local --node <worker> --tag v0.1.4-devfixes
```

Uses paths `/mnt/kubegenx-test` and `/mnt/kubegenx-state-test`, PVs `kubegenx-data-test` / `kubegenx-state-test`, and SCC `kubegenx-shared-test` bound to the test namespace service accounts.
