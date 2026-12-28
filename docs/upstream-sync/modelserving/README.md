# ModelServing Index baseline for production 1.0

This integration branch is an intermediate development baseline. Do not deploy it to workloads that depend on downstream extensions.

| Reference | Commit |
| --- | --- |
| Production parent | `73148c8c11f9cd5a3a097cc240f73c4904c71b03` |
| Common ancestor | `5452793138a904c2a4544dd771722578cef0fc49` |
| [Upstream main snapshot](https://github.com/volcano-sh/kthena/tree/09aec0f1a260d1fadbcb15cabfd0e9124bc0b2de) | `09aec0f1a260d1fadbcb15cabfd0e9124bc0b2de` |
| Aligned tree | `51a973e3a4a88a5282347e96b27ed03db3702ea5` |

## Scope and provenance

[commits.csv](commits.csv) indexes the 102 non-merge upstream commits touching `pkg/model-serving-controller/` since the common ancestor. Each row shows paths inside the module, paths with adaptations or shared integration, and the count of other paths. The snapshot captures the final upstream tree, including later replacements and reversions. The list records provenance only. Git ancestry is unchanged and a listed commit may also modify out-of-scope files.

[files.csv](files.csv) records Git blob IDs for all module paths in either tree and each integration file changed outside the module. A dash indicates an absent blob. The dispositions are:

- **upstream** — matches the target blob exactly.
- **dependency-adapter** — release 1.0 keeps LWS 0.7's one-argument AddLWSVariables and the apimachinery 0.34 dump import.
- **integration** — shared application wiring, chart and RBAC changes, module metadata or generated files using the production API surface. The shared integration started from the earlier local experiment `8182ae2b`. The readiness gate requires pods/status access. The PD converter omits unused worker templates and declares discovery at creation.
- **retired** — absent from this intermediate baseline. The original file is available in the production parent. This includes downstream-only capabilities that still require porting.

The production versions of Go, Kubernetes, LWS, manager health monitoring and certificate handling are retained. Router and Autoscaler source are unchanged. Ranktable, Pod Ranktable, PodDiscovery, Rollout Guard, downstream topology handling and downstream lifecycle fixes are outside this stage. Retaining topology API fields alone does not enable scheduling behavior. Hash and fault isolation are outside this snapshot.

## Verification

Run from the repository root on the aligned tree.

```sh
git diff 09aec0f1 51a973e3 -- pkg/model-serving-controller/
git log --no-merges --oneline 54527931..09aec0f1 -- pkg/model-serving-controller/
make generate
git diff --exit-code
go build -o /tmp/kthena-index-manager ./cmd/kthena-controller-manager
go test -count=1 ./pkg/model-serving-controller/... ./cmd/kthena-controller-manager/... ./pkg/controller/... ./pkg/model-booster-controller/... ./pkg/apis/workload/...
helm template ms-index charts/kthena --set workload.enabled=true
```

The scoped run passed 617 top-level tests. In a separate Kubernetes 1.34.1 envtest API server and etcd, the production parent created two ModelServings using default and Volcano scheduler settings. Each had one ServingGroup, one decode Role, one entry and one worker. After stopping the original controller, applying the new ModelServing CRD and starting the aligned controller, all nine UIDs remained unchanged (two ModelServings, four Pods, two ControllerRevisions and one PodGroup). Both workloads reported one available replica. Scaling the default-scheduler workload from one to two and back to one converged. A new entry received the role-ready gate while existing entries were retained.

The harness simulated Pod status and ran only the ModelServing controller with webhooks disabled. It did not exercise kubelet, actual Volcano scheduling, admission, inference or downstream plugins. This healthy handoff test does not cover failed Pod recovery or in-flight upgrades.

## Next synchronization

Compare the new upstream tag against `09aec0f1` for upstream changes and compare downstream HEAD against `51a973e3` for local changes. Recheck the two dependency adaptations when changing Go module versions. Do not infer synchronization from a merge base alone.
