# K134 移植后的 Kind 验证

**内网移植前请先复核以下四项。** 代码终点为 `57bc354c`。第一轮使用该提交构建的 Controller Manager 和 Router，在本地 Kind Kubernetes v1.34.0、Volcano、LWS CRD 环境运行。临时验证镜像通过 Go overlay 加入四项候选修改，未写入分支，也未计入 [53 笔移植](k134-recovery-92.md)。

|验证范围|已推送代码|临时验证镜像|
|---|---|---|
|Controller Manager 集群套件，排除两项 ModelBooster 测试|56 项顶层测试，51 通过，5 失败|只复跑失败的 5 项，5 项通过|
|Ranktable 和 Rollout Guard|Index、Hash 均通过挂载、生成、阻止更新、放行更新和清理检查|未重复执行|
|保留 partition 的缩零与再扩容|Index 两种粒度同时保留驱逐下限通过。Hash 两种粒度单独保留 partition 通过，保留超出副本数的驱逐下限失败|Index 和 Hash 分别按 ServingGroup、Role 同时保留两项配置，4 组通过|
|ModelServing 和 Controller Manager 单测|12 个包通过|包含新增回归用例，12 个包通过|

## 失败场景和处理建议

### 1. Hash 长名称导致 Entry 就绪条件缺失

`TestModelServingHashGangRecovery/default-scheduler` 在 300 秒后超时，同一测试中的 Volcano 子用例通过。两者的实例名称长度不同。拼接名超过 63 字符时，实际 Pod 使用 `HashPodName` 缩短，`readiness_gate.go` 却用 `GeneratePodName` 生成队列键和查找 Worker。Worker 已 Ready，Entry 容器已就绪，但 Pod 缺少 `modelserving.volcano.sh/role-ready` 条件。

可参考前一轮集成的 `92852fa8` 及其测试前置 `da799de8`。这两笔在 92 笔范围之外。候选实现按完整实例标签识别 Hash，统一 Entry 与 Worker 的命名规则，过滤其他实例的成员。复验长短名称和 Worker 删除后的条件回落。仅切换调度器无法解决名称不一致。

### 2. Index 已回收 Role 后，迟到删除通知阻塞补建

关联第 84、85、92 笔的删除、通知和缩零路径。以下三项均复现了这一问题。

- `TestModelServingPartitionDeletedGroupHistoricalRevision`
- `TestModelServingRolePartitionScaleUp`
- `TestModelServingPodRecovery`

RoleRecreate 下，先前的处理已从 Store 回收 Role。迟到通知在 `processPodDeletionLocked` 再次调用删除，返回 `role ... not found`，待处理记录一直存在。`checkPendingPodDeletion` 同时以 `deletion awaits recovery handoff` 拒绝补建。普通恢复也会触发，不能只针对 partition 修复。

候选逻辑保留 UID、实例归属和删除回调检查。仅当策略是 RoleRecreate、目标 Role 已不存在、同一 Role 实例也没有存活成员时，消费迟到通知，允许后续补建。仍有兄弟 Pod 或查询失败时不能简单丢弃通知。

### 3. Index 刷新可用性时漏发 RoleRunning

第 57 笔相关。`TestModelServingRoleStatusEvents` 在集群中只收到 RoleCreating。先执行的 `refreshRolloutAvailability` 直接更新 Store，后续调谐看到状态已是 Running，无法再发现状态变化。候选实现复用 `updateRoleStatus`，补测连续刷新两次只发送一次事件。

### 4. Hash 驱逐下限与缩容冲突

第 91 笔相关，由额外集群测试发现。ServingGroup 设置 `minAvailable: 3`，或 Role 设置 `roleMinAvailable.decode: 3`。从 5 缩至 2，保留原下限。Webhook 接受更新，`ValidateHashReconcile` 再次执行新建时的上限检查，CR 出现 `InvalidHashSpec`，5 个 Pod 继续运行。单独设置 `partition: 0` 仍可复现。

候选方案将副本上限限制在准入阶段，运行时继续检查下限格式、互斥和 Role 名称。未修改存储值或实际驱逐判定。切换候选镜像后，原对象 UID、generation 和下限均不变，实际副本与可用副本自动收敛到 2。

**需要确认运行时语义。** 原 `TestHashValidationScope` 要求零副本且驱逐下限为 1 时返回致命错误。运行时没有旧对象，无法区分合法保留与绕过 Webhook 新写入的越界下限。候选方案允许两者继续调谐，新增或修改超限值仍由正常准入拒绝。本次测试覆盖配置和缩容，未开启实际 Pod 驱逐 Webhook 做节点排空。

## 复测入口

在独立 Kind 集群预装 Volcano、LWS CRD 和测试镜像。确保 KUBECONFIG 指向专用集群，TAG 对应本轮镜像。测试框架会安装和卸载 Helm release。

```bash
go test -count=1 -timeout=65m -v -skip '^TestModelCR' ./test/e2e/controller-manager
go test -count=1 -timeout=32m -v -run '^TestModelServing(HashGangRecovery|PartitionDeletedGroupHistoricalRevision|RolePartitionScaleUp|PodRecovery|RoleStatusEvents)$' ./test/e2e/controller-manager
```

额外缩容检查使用 5 → 2 → 0 → 2，逐次验证存储的 partition 与驱逐下限仍为 3，并等待真实 Ready Pod 数等于目标。正副本时分别检查新建越界 partition、主动改成越界 partition 和调高驱逐下限均被准入拒绝。合入候选修改后应重新运行全套，避免把定向复测当作全量通过。
