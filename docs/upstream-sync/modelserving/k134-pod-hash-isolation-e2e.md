# R2 · Pod Hash 与故障隔离端到端验证清单

适用于在 R2 基线之后依次移植 `1cd9cf89`（Pod Hash）和 `79b0b677`（故障隔离）的内网版本。先验证单独开启插件的行为，再验证隔离。重点检查三件事：**保留的 Pod 还在、该换的实例身份换了、无关实例没有被重建**。仅看 ModelServing 最终 Ready 会漏掉误删现场和额外重建。

- 内网已部署产品环境按第 1～5 节操作，使用独立测试负载和实际的上层服务账号。记录 Controller Manager 和 Webhook 的镜像摘要、启动参数、调度器和插件配置。
- 仓库自动化见第 6 节，只在专用集群执行。重启 Controller、停用控制循环、模拟超时和删除兜底都在隔离测试环境进行。
- 本版沿用[已评审的隔离协议](../../proposal/modelserving-isolation-protocol.zh-CN.md)。上层写注解、逐个脱管、最后清除注解。没有 `phase`、`Completed`、自动解锁或 Kthena 确认步骤。

**建议第一轮先跑 H1～H3、I1～I5、R1～R5 和准入反例。** 先跑通普通 Hash，再开启 pod-hash。对照 H3、I3、R3 时使用相同拓扑和 `recoveryPolicy: None`，确保只有退出方式发生变化。第二轮补齐故障注入、升级回退和内网插件联动。

## 1. 准备负载和判定依据

使用能稳定 Ready 的测试镜像。基础负载设 2 个 ServingGroup，每个包含 1 个 prefill 实例（仅 Entry）和 2 个 decode 实例（各 1 个 Entry、1 个 Worker），共 10 个受管 Pod。预留额外容量和配额，整组隔离一次后需同时容纳 10 个受管 Pod 和 5 个现场 Pod。单成员场景另建小负载。

分别创建 Index、普通 Hash、Hash + pod-hash 三种负载。插件在创建时指定，以下为第三种的配置片段。

```yaml
spec:
  replicaIdentity: Hash
  recoveryPolicy: None
  plugins:
    - name: pod-hash
      type: BuiltIn
```

测试前记录两个 ServingGroup 和每个 Role 实例的成员。以下命令只读，适用于 Hash 负载。先将 `NS`、`MS` 设置为测试命名空间和 ModelServing 名称，在同一个 Bash 会话中运行。表中依次为 Pod 名、UID、ServingGroup 名、Role ID、完整组 ID、完整 Role 实例 ID、rank、控制者 UID、删除时间。

```bash
set -eo pipefail
: "${NS:?请设置测试命名空间}" "${MS:?请设置 ModelServing 名称}"
OUT=$(mktemp -d)
MS_UID=$(kubectl -n "$NS" get modelservings.workload.serving.volcano.sh "$MS" -o jsonpath='{.metadata.uid}')
snapshot_members() {
  kubectl -n "$NS" get pods -l modelserving.volcano.sh/group-instance-id -o json |
    jq -r '.items[] | .metadata as $m | $m.labels as $l |
      [$m.name, $m.uid, $l["modelserving.volcano.sh/group-name"],
       $l["modelserving.volcano.sh/role-id"], $l["modelserving.volcano.sh/group-instance-id"],
       $l["modelserving.volcano.sh/role-instance-id"], $l["modelserving.volcano.sh/rank"],
       ([$m.ownerReferences[]? | select(.controller == true) | .uid][0] // "-"),
       ($m.deletionTimestamp // "-")] | @tsv' | sort
}
snapshot_members > "$OUT/before.tsv"
awk -F '\t' -v uid="$MS_UID" '$8 == uid' "$OUT/before.tsv"
```

在部分脱管、全部退出但尚未解锁、补建稳定后三个时间点，分别执行 `snapshot_members > "$OUT/partial.tsv"`、`snapshot_members > "$OUT/paused.tsv"`、`snapshot_members > "$OUT/after.tsv"`。这份快照含同命名空间其他 Hash 负载，按第 8 列等于 `MS_UID` 统计受管 Pod。现场按隔离前记录的原 Pod 名和 UID 逐一 GET 复核，不把所有无主 Pod 都算成本次现场。

**每个成功用例都要满足以下条件。**

1. 现场保留原 UID，无控制型 OwnerReference、无删除时间，后续重启或扩缩容也未被重新接管。原 Pod 已经 Failed 时不要求它恢复 Ready。
2. 默认资源充足时，受管成员数恢复至期望值，按完整组 ID、完整 Role 实例 ID、rank 分组后每个位置只有一个受管 Pod。检查 rank 集合完整，不能只对比总数。最终 `status.availableReplicas` 等于期望 ServingGroup 数。
3. 没有额外故障的非目标成员保持原 UID。记录从清除注解到首个替代 Pod 创建、全部替代 Pod 创建、负载 Ready 的三个耗时。检查事件和日志中是否持续出现 `AlreadyExists`、`PendingWrite` 或重复创建、删除。

## 2. 先测 Pod Hash 和正常 Recovery

| 编号 | 操作 | 通过标准 |
| --- | --- | --- |
| H1 | 分别创建三种负载。Hash + pod-hash 使用长名称，交换 pod-hash 与 headless-service 的配置顺序 | Index 和普通 Hash 保持原命名。开启插件后 Entry、Worker 均带 5 字符随机后缀，名称不超过 63 字符，配合 Headless Service 时 hostname 与最终 Pod 名一致。通过标签读取身份和 rank |
| H2 | `None` 下先删除一个 Worker，稳定后再删除 Entry。另做一次仅容器重启 | 重建 Pod 的 UID 改变，新名字可以变化。存活同伴 UID、完整组 ID、Role 实例 ID 和原 rank 不变。容器重启时 Pod 名和 UID 不变 |
| H3 | **对照组**。Controller 已观察到稳定负载，普通 Hash + `None`，不写隔离注解，同时删除同一 decode 实例所有 Pod，保持其他实例运行 | 在 Controller 连续运行且仍需该副本时，恢复原 Role 实例 ID。与 I3、R3 的新 Role 实例 ID 对比 |
| H4 | 分别执行支持原地更新的镜像升级、重建式滚动升级、扩容、缩零再扩回 | 原地升级保持 Pod UID 和名称，目标镜像生效。重建按配置的更新预算、partition 和版本推进，扩缩容后无多余受管成员 |
| H5 | 在 Index 下启用 pod-hash，或重复配置、携带 scope/config、创建后增删插件 | 非法请求被拒绝。已有负载及成员不发生变化 |

## 3. 三种隔离粒度

### 每笔操作的顺序

1. 在已经存在的 ModelServing 上写入 `workload.kthena.io/fault-isolation`。下表中的 `P`、`Q` 是实际 Pod 名，`G`、`R` 分别取 `group-name` 和 `role-id` 标签。一次仅发一笔，不在目标正在删除、扩缩容或升级时发起。
2. 写入成功即可开始。对每个 Pod 重新 GET，校验原 UID、resourceVersion 和控制者。一次原子 Patch 移除指向本 ModelServing 的控制型 OwnerReference、注解 `scheduling.k8s.io/group-name` 和标签 `modelserving.volcano.sh/scale-owner`。仅当该 Role 使用 headless-service 时同时删除 `modelserving.volcano.sh/name`。保留其他引用及身份信息。
3. 多成员场景先处理一个，等待至少一次目标 reconcile，确认未补位、未删除剩余成员。再处理其余成员。全部退出后保留注解再观察一次，目标缺口仍应暂停。
4. 核实无在途写入，校验 ModelServing UID 和本次注解原值，由上层删除该注解。保留现场至补建完成，再做第 1 节核对。快速操作和中断用例按第 4 节改变时间顺序。

| 粒度 | 注解值示例 | 每项都需覆盖的允许策略 |
| --- | --- | --- |
| 单 Pod | `{"scope":"Pod","name":"P"}` | Hash + pod-hash，`None` |
| 批量 Pod | `{"scope":"Pod","names":["P","Q"]}` | Hash + pod-hash，`None` |
| Role 实例 | `{"scope":"Role","name":"G/R"}` | 普通 Hash 和 Hash + pod-hash，分别验证 `None`、`RoleRecreate` |
| ServingGroup 实例 | `{"scope":"ServingGroup","name":"G"}` | 两种 Hash 配置分别验证 `None`、`RoleRecreate`、`ServingGroupRecreate` |

### 必测结果

| 编号 | 隔离目标 | 解锁后应观察到的变化 |
| --- | --- | --- |
| I1 | 单个 decode Worker，再单独测 Entry | 只替换目标 rank，Pod 名和 UID 均变化，原 Role 和 ServingGroup 身份不变。基础负载最终 10 个受管、1 个保留 |
| I2 | 一笔批量请求跨 Role、跨 ServingGroup。让一个 decode 实例保留 Entry，另一个 decode 实例两个成员都退出 | 前者原实例补 rank，后者分配新 Role ID。两个 ServingGroup 的其他成员仍在，完整组 ID 均不变。基础负载最终 10 个受管、3 个保留 |
| I3 | 同一 ServingGroup 中选定一个 decode 实例，脱管其全部成员 | 原 Role ID 不再出现在受管成员中。新 Role 下 rank 0、1 齐全，另一个 decode 和 prefill 的 UID 不变。最终 10 个受管、2 个保留 |
| I4 | 整个 ServingGroup 的 5 个 Pod | 分配新组 ID 和新 Role 实例 ID，另一组全部 UID 不变。最终 10 个受管、5 个保留 |
| I5 | Pod 隔离分别选择只有 Entry 的 prefill、单组单 Role 单 Pod。另测隔离组内唯一的 Role | 仅 Role 清空就换 Role ID。最后一个受管成员退出、整组清空时，组 ID 和 Role 实例 ID 都换。补建层级由剩余受管成员决定 |

每行从干净负载开始，分次测试的保留数按单次计算。`I2` 还应拆成同一 Role 内批量、同组跨 Role 两组变体。保留现场计数不包含明确放弃并删除的 Pod。

## 4. 异常、重启与并发

优先跑 **R1～R5**。每次保留隔离前后的 UID，重启时记录实际接管的 Controller Pod UID 或 Leader 变化。对时序敏感的场景，先用单测固定读写顺序，再在真实集群重复操作。没有证据表明命中目标时间窗口时，记录为“未命中”。

| 编号 | 如何触发 | 判定依据 |
| --- | --- | --- |
| R1 暂停范围 | 普通 Hash + `None`，隔离一个 decode 实例。仅脱管 Entry 后中断上层，重启 Controller，再让同组另一个 decode 的 Worker 丢失 | 目标不提前恢复，余下 Worker 不被连带删除。另一实例按原身份补齐。上层恢复后按原 UID 跳过已成功的 Patch，处理剩余成员再解锁 |
| R2 错过请求 | 分两次测。先快速连续执行完整隔离。再在专用集群保持 Webhook 可用、暂时停用 ModelServing 控制循环，完成 Role 脱管和清除注解后恢复控制循环 | 两种情况都只补一个新 Role，保留目标现场。停用控制循环只能验证重新启动后的路径，不能代替 R4 的轮内竞争 |
| R3 部分脱管、部分删除 | 按协议“兜底恢复业务”操作。保留 Entry，删除同一实例剩余受管 Worker，等原 UID 消失后再清注解。Role 和 ServingGroup 分别按允许策略测试 | `None` 下也必须更换已清空实例的 Hash，不能按 H3 恢复旧身份。删除未完成时不解锁。整组用例还要覆盖某个 Role 全部删除、其他 Role 有保留现场 |
| R4 跨轮竞争 | 重复 R3，删除确认后立即清注解。分别在部分脱管后、解锁前后重启 Controller。核对日志或审计中的 ModelServing GET、Pod LIST、清注解与最后一个 DELETE 的顺序 | 即使两次读到的注解都为空，或 Pod 缓存仍有旧 Worker，最终也不复用空 Role 的旧 ID，不持续报同名冲突。精确时序用 `TestHashIsolationSnapshotFence` 补测 |
| R5 连续隔离 | 第一组保留一个 Pod、其余删除并解锁，随即向第二组提交隔离，不覆盖第一笔请求。另测同一 Worker rank 连续隔离 3 次，每次等补位稳定 | 第二组暂停不影响第一组换组 ID。连续隔离同一 rank 后有 3 个不同的旧 UID，只有 1 个该 rank 受管。再正常删除当前 Role 全部受管成员，`None` 恢复当前 Role ID |
| R6 真实故障 | 设置正值 `restartGracePeriodSeconds`。用 `None` 触发 Failed，在删除提交前发起 Pod 隔离。另用 `RoleRecreate` 先发起 Role 隔离，再触发 CrashLoopBackOff 或容器重启。观察超过宽限期 | 暂停生效后不再对目标发起故障删除。已提交的删除不可撤销，记录其时间。完成脱管并解锁后可以恢复 |
| R7 提前解锁 | 仅用一次性普通 Hash 负载，Role 只脱管一个成员就清注解。另测未脱管任何成员直接取消 | 已知边界：Webhook 允许提前清除，可能持续 `AlreadyExists`。核对原实例后重发同一请求，补齐脱管并解锁，恢复后不再冲突。无脱管取消时所有 UID 不变 |
| R8 补建受阻 | 用测试命名空间配额阻止替代 Pod 创建，另测额度足够但设备不足。恢复配额或调度容量 | 前者检查 CREATE 拒绝事件，后者检查 Pending 和调度事件。现场不丢失，条件恢复后按实际缺口补齐。记录受阻时长，不把 Pending 直接判成重复补建 |
| R9 结果未知 | 有故障注入条件时，分别模拟 Patch 响应丢失、CREATE 已落库但客户端超时、创建期间切主 | 上层先 GET 并核对原 UID，避免重复修改新对象。同一控制进程重试未决 CREATE 时复用原名。切主允许短暂重复，符合清理条件的重复 rank 最终收敛；身份冲突时应保护现场并报错 |

**准入反例**用 server-side dry-run 或一次性负载执行。每次只改变一个条件，保留拒绝响应并确认资源未变。

- 创建时带隔离注解、Index 隔离、普通 Hash 请求 Pod 隔离、Pod 配 `RoleRecreate`、Role 配 `ServingGroupRecreate`。
- 空或重复的 `names`、同时填 `name` 和 `names`、错误的 Role 名格式、未知字段 `timeout` 或 `phase`、直接把活动请求改成另一目标。
- 无请求时移除控制引用、请求与目标不匹配、只删控制引用却遗漏已有的 PodGroup 或 scale-owner 字段、Headless Service 场景遗漏 name 标签、同时改动受保护身份。

## 5. 内部插件和存量行为

按产品实际启用的能力逐项核对。未部署的能力标记为“不适用”并写明环境。具备条件时至少走一遍真实上层接口，核对操作账号、Patch 顺序及失败重试。

| 组件 | 验证场景和预期 |
| --- | --- |
| Headless Service | 开关各测一次。开启时单 rank 替换的对应 Service 名称、UID 不变，检查 EndpointSlice 的 targetRef UID 和地址最终不含旧 Pod。整 Role 或整组替换时旧关联 Service 被清理，新 Service 正确建立。关闭时旧 Pod 可保留 name 标签，但不得被接管 |
| Volcano / PodGroup | 检查脱管 Pod 不再关联原 PodGroup，替代 Pod 关联正确。单 Role 替换且组仍存活时不误删整组 PodGroup。整组替换后旧 PodGroup 最终清理，新组可调度。另用默认调度器跑一遍 |
| HPA 与驱逐保护 | 查看 `/scale` 的实际 selector，稳定后每个 ServingGroup 只有一个受管代表，旧 Pod 不参与。另用两组单 Pod、`minAvailable=1` 场景做 Eviction dry-run：隔离一组后另一组受保护，补齐后可驱逐 |
| RankTable / Pod Discovery | `ranktable`、`pod-ranktable` 分别搭配 `pod-discovery`。比对实际挂载的 ConfigMap、成员、设备数和地址。更新后不含旧设备或旧 IP，不重复统计同 rank，不因清理旧现场误删新表 |
| Rollout Guard / Bootstrap | 保持 rollout-version 不变使新模板被阻止，隔离后按已接受版本补建，放开版本再正常升级。另测隔离启动种子实例，旧实例转 Ready 不能放行后续实例，新种子满足条件后才放行 |
| 生命周期 | 保留历史现场，依次执行扩容、缩容、缩零、重新扩容、Role 原地及重建升级、删除 ModelServing。检查受管资源按策略变化，旧现场 UID 保持，删除后无遗留受管 Service、PodGroup。最后由上层按记录的 UID 清理现场 |
| 升级和回退 | 用旧版本已有的 Index、普通 Hash 负载验证升级后无意外重建。回退前结束隔离并核实补建，迁移或清理旧版本不识别的插件及身份模式负载。核对 Controller 和 Webhook 版本配套 |

## 6. 仓库用例入口

以下命令在仓库根目录执行。单测可精确复现同一轮的读写交错，不能替代实际 Webhook、调度和切主测试。

```bash
go test -count=1 -race ./pkg/model-serving-controller/... \
  -run '^Test(PodHash|Hash(Isolation|Detach|DoubtfulBirth|LastMemberLoss|MissingWatch|SteadyReadBudget))'
```

**以下 E2E 命令只用于专用集群。** [TestMain](../../../test/e2e/controller-manager/test_suite_test.go) 会在 `dev` 安装、卸载 Helm release `kthena`，创建和删除测试命名空间。部分用例会重启 Controller Manager 或修改启动参数，按单副本部署验证。内网已安装产品的环境按前五节测试，避免直接运行该框架。

先按 [E2E 环境说明](../../../test/e2e/README.md) 准备依赖，确认 kubectl、Helm 和 Go 客户端指向同一专用集群，Volcano 和所需 CRD 可用，Chart 引用的镜像在内网可拉取。设置 `TAG` 为本次构建标签。串行运行三条命令，检查每次安装用的实际镜像。

```bash
set -eo pipefail
: "${TAG:?请设置待测镜像标签}"
export TAG
kubectl config current-context
go test -v -count=1 -timeout=20m ./test/e2e/controller-manager \
  -run '^TestModelServingPodHash(InPlace)?$'
go test -v -count=1 -timeout=20m ./test/e2e/controller-manager \
  -run '^TestModelServing(Isolation|HashIsolation)'
go test -v -count=1 -timeout=20m ./test/e2e/controller-manager \
  -run '^TestModelServing(HashIdentityAdmission|HashLastPodLoss|HashGangRecovery|HashRollout|HashPartitionRollback|HashMetricSelectors|ScaleDown|PodRecovery)$'
```

按当前源码三组分别匹配 2、15、8 个顶层用例。用例名有变化时检查实际 `=== RUN` 和 `SKIP`，不能把零匹配当作通过。自动化只覆盖部分组合，尤其要手工补测跨组批量、真实上层重试、配额不足和内部镜像配置。

| 重点 | 可对照的测试源码 |
| --- | --- |
| 名称、Entry/Worker、原地更新 | [Pod Hash](../../../test/e2e/controller-manager/model_serving_pod_hash_test.go) |
| Webhook、Headless Service、Volcano、非目标恢复 | [Hash 隔离](../../../test/e2e/controller-manager/model_serving_isolation_test.go) |
| 三种粒度、故障中断、混合退出、插件 | [隔离专项回归](../../../test/e2e/controller-manager/model_serving_isolation_regression_test.go) |
| 跨轮、旧缓存、历史 UID、连续请求 | [Controller 隔离单测](../../../pkg/model-serving-controller/controller/hash_isolation_test.go) |
| 创建重试、重复 rank 和就绪保护 | [Pod Hash 单测](../../../pkg/model-serving-controller/controller/pod_hash_test.go) |

## 7. 回传结果

每个用例记录一行。失败时附隔离注解变化、各阶段快照、ModelServing status、相关 Event 和带时间戳的 Controller 日志。对同名冲突保留旧 Pod UID、旧 Role ID、尝试创建的名称及解锁时间。用例结束后复核 Controller 参数和副本数已恢复。

| 用例 / 配置 | 镜像版本 | 原 UID、组 ID、Role ID、rank | 实际变化和耗时 | 通过 / 失败 / 未命中 / 不适用 | 证据位置 |
| --- | --- | --- | --- | --- | --- |
| R3 / Hash / None | 待填 | 待填 | 待填 | 待填 | 待填 |
