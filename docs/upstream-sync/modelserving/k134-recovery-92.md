# K134 第二阶段移植记录

在 `codex/production-1.0-ms-hash-k134-r2` 上逐笔核对了 92 笔历史提交，恢复 53 笔，跳过 39 笔。每笔恢复单独提交。下表按原提交顺序排列，编号始终指向同一笔内部历史。提交数不能用来推算独立缺陷数。

## 给内网 AI 的执行说明

1. 先按[内网任务书](k134-cherry-pick.md)确认第一阶段已完成。对照保存在内网的对齐前版本，补列本参考分支缺失的内部改动。已完成第二阶段的分支只查差异，避免重复应用。
2. 核对 `00-ebbdd717.patch`，补齐 Hash 长名称的 Entry 入队和 Worker 就绪查找。该补丁在 92 笔之外。然后读取[完整 CSV](k134-recovery-92.csv)，按序号逐行处理。原始 SHA 用于追溯问题和测试。具备同一 Index 和 Hash 基线时，优先检查并移植 **移植后 SHA**。例如第 02 笔原提交为 `db03bc74`，适配后为 `b8e7bc30`。二者只选一份。跳过行的移植后 SHA 为空，检查内网等价路径再决定是否跳过。
3. 只在目标仍缺对应行为时执行下列操作。冲突时保留目标的身份管理、版本解析和生命周期入口，按本表补具体行为。每次验证后登记内网新 SHA、冲突解决和测试结果。发现新的产品语义冲突时先列明场景和差异，交由负责人决策。
4. 迁移至已含 Hash 的 v1.2.0 时，再按最新基线复核每一行。内部专有能力继续保留。通用修复先复现，目标已修则记录证据后跳过。CSV 中的社区 SHA 和 PR 候选只用于定位，未核对未来版本，也未提交 PR。

```bash
# 示例仅对应第 02 笔，先确认当前工作区干净且已获取参考分支
git show --stat db03bc74
git show b8e7bc30
git cherry-pick -x b8e7bc30
git diff --check HEAD^ HEAD
go test -count=1 ./pkg/model-serving-controller/... ./cmd/kthena-controller-manager/...
```

## 范围和证据

- 原始 92 笔来自 `54527931..73148c8c` 第一父链。第一阶段采用社区快照 `09aec0f1`，集成 Hash 到 `9c1df837`，随后 `5dee2de0` 仅增加任务书。独立兼容提交 `ebbdd717` 对齐 Hash 的就绪门控。
- 第二阶段代码范围为 `ebbdd717..0886ed85`，含 53 笔。不要把第一阶段、文档和合并提交计入恢复笔数。
- 逐笔以实际移植前 HEAD 复演三方合并。38 笔有冲突，11 笔无冲突但结果树经过调整，4 笔原样应用。跳过的 39 笔中 29 笔已有对应实现，6 笔被后续替代或撤销，2 笔属于基线或生成物差异，2 笔按决策保留目标行为。
- “冲突”列是复演时冲突文件数，空缺用横线表示，不能解释为零冲突。可用 `git merge-tree --write-tree --name-only --no-messages --merge-base=<原始SHA>^ <处理前HEAD> <原始SHA>` 复核。原样应用表示结果树与移植后提交相同。冲突路径与最后实际修改的文件可能不同。
- CSV 含完整 SHA、两类路径、测试和社区线索，多值以 ` | ` 分隔。测试包来自原移植逐笔通过日志，R2 端点复验见 [Kind 和单测记录](k134-kind-validation.md)，新增测试函数只列补丁新加的顶层测试。跳过项不推定单独跑过测试。源码行号可能漂移，优先按函数或字段检索。

## 跨提交的取舍

- **对象归属与恢复**（27、56、67、78、84、85、87）按 UID 保护替代实例，迟到的旧事件不能误删新成员。None 策略对终态 Failed Pod 的处理还要遵守禁用和宽限期配置。
- **版本与伸缩**（35、44、46、47、69、71、79–81）保留社区碰撞计数和历史解析。已有实例按已应用版本恢复，缺少历史证据的新实例按分区选版。全部 Role 缩零时释放空身份，可用副本数为 0。
- **成员持久化**（50、57、59、70、72–74）后续提交撤销的私有 ConfigMap 不再引入。不可变校验、创建完成证据和清理时序分别核对。
- **预算与准入**（37、54、55、60、64、91、92）区分滚动预算和驱逐保护。以 5 副本、partition 为 3 为例，缩到 2、0 再回到 2 保留 3。正副本时新建 2 副本或主动修改成超出 2 的值仍拒绝。零副本延续原有校验豁免。
- **内部能力**（02、21–23、38–43、76、77、83、88、89）复核插件注册、回调、模板和实际挂载。Rollout Guard 阻挡模板更新时仍允许单独调整副本数，同时检查 RolloutBlocked 条件。


## 第 01–26 笔

|序号|原提交及标题|处理方式|移植后提交|冲突|处理依据与保留行为|
|---|---|---|---|---:|---|
|01|`3df62aea` feat: add plugin-owned headless service lifecycle|已有对应实现|—|—|Headless Service 已由插件管理，社区 80096a02、87c71b98 已覆盖按 Role 创建和归属检查。移除插件后的遗留 Service 另随 06、67 验证，避免引入旧接口。|
|02|`db03bc74` feat: add ranktable plugin|适配移植|`b8e7bc30`|10|复用已有示例和 RBAC，接入 Ranktable 校验、模板监听和可选回调。|
|03|`9f3a70c3` feat: add ModelServing eviction protection|已有对应实现|—|—|驱逐保护和准入已有 ebaa6d8c。完整成员检查归 28、65，预算边界归 91。|
|04|`ebb38264` feat: add ModelServing topology affinity|适配移植|`88eb4ef2`|9|复用现有 API 和 CRD，在 Index 和 Hash 的 PodGroup 管理中补拓扑配置和校验。|
|05|`ac0bba42` style: normalize ranktable plugin formatting|原补丁移植|`876e3111`|0|沿用原提交的格式调整。|
|06|`4c0aa5d6` fix: integrate production plugin deletion lifecycle|适配移植|`074bd22d`|1|保留工作队列清理与 UID 校验，接入 ServingGroup 删除回调。|
|07|`d111f4e8` chore: refresh generated CRD documentation|基线或生成物差异|—|—|仅刷新 CRD 文档。用本分支的生成器跟随对应 API 产出，避免覆盖 Hash 字段。|
|08|`d025e9df` support servingGroup maxSurge|已有对应实现|—|—|ServingGroup maxSurge 已由 1848618d 提供。临时容量与显式缩容的组合留给 60、64。|
|09|`35852084` update|已有对应实现|—|—|与 cd3c4610 补丁等价。保护实例的预算后续修复仍需 54、55。|
|10|`8c6d3465` support role maxSurge|已有对应实现|—|—|Role maxSurge 已由 b6649a3d 提供，当前有 Role surge 创建和回收逻辑。|
|11|`1fa88fa8` add servingGroup and role maxSurge e2e test|已有对应实现|—|—|对应 33ba9e9c，已有两层 maxSurge E2E。|
|12|`964bd1be` fix e2e error|已有对应实现|—|—|对应 755ff04a，独立三方预演也为空。|
|13|`f0d390fa` fixed by comments|已有对应实现|—|—|对应 12a29fbf。保留当前稀疏序号和版本处理。|
|14|`81743451` update modelserving status|已有对应实现|—|—|对应 0be9634a。这里是基础状态计算，不能替代 81 的 partition 收敛修复。|
|15|`a2929656` fix: adapt maxSurge to the production baseline|基线或生成物差异|—|—|原为向旧 production 回移 maxSurge 调整测试与文档。当前已使用上游实现，不移植旧基线差异。|
|16|`c3dd6ab5` feat: support coordinated proportional Role rolling updates|已有对应实现|—|—|社区 09e67b12 已有比例协调滚动，保留现有协调器，见 68、75、82。|
|17|`0649cde3` test: cover coordinated Role rollout with maxSurge|适配移植|`55d647ac`|0|补齐 ControllerRevision 和实际 Pod，适配协调滚动测试。|
|18|`6285e8ca` fix check role ready function|已有对应实现|—|—|受保护旧组按已应用版本判 Ready。当前 appliedRoleTemplate 和历史布局测试已有对应，新增组问题归 69。|
|19|`32d4e830` Enhance panic protection|已有对应实现|—|—|roleReplicas 在 replicas 为空时提供默认值，当前 NilRoleReplicas 探针通过。保留新实现。|
|20|`9ed1f4a5` fix: reconcile partition-protected Role readiness and replicas|已有对应实现|—|—|已有组受 partition 保护时沿用历史模板，数量按当前目标处理。不要覆盖社区历史解析。完全无成员见 71，新建组见 69。|
|21|`1bc654c3` fix: update ranktable when pods start running|适配移植|`27f70417`|5|Index 和 Hash 接入可选 Running 回调。|
|22|`199592a8` fix: refresh ranktable after pod deletion|适配移植|`047618b8`|2|复用事件通知逻辑，接入可选 Delete 回调。|
|23|`f77c93d4` fix: refresh group ranktable after role deletion|适配移植|`c1dece35`|1|复用已有 Role 清理回调与 PodLister，刷新 Group 级 Ranktable。|
|24|`0dff47b9` fix: collect metrics from recovered restarted pods|已有对应实现|—|—|b96122b9 已按新指标采集路径保留恢复 Ready 后继续采集的行为，避免重复修改 Autoscaler。|
|25|`97c7a562` fix: clamp percentage maxUnavailable to one|后续替代或撤销|—|—|百分比预算最少为一的中间规则已被后续预算语义替代。不能直接改回早期取整规则，零副本见 37。|
|26|`157c110b` refactor: use Kubernetes sets in controllers|已有对应实现|—|—|Controller 和 Router 已使用 Kubernetes sets，社区 a97b1291、22863ecd 有对应。无需重复改全仓依赖。|

## 第 27–45 笔

|序号|原提交及标题|处理方式|移植后提交|冲突|处理依据与保留行为|
|---|---|---|---|---:|---|
|27|`3e0e5338` fix: recreate orphaned model serving pods|保留目标行为|—|—|保留 OwnerReference 保护。不能仅凭同名和标签删除其他归属或无主的 Pod。|
|28|`76c9e6d3` fix: require complete roles for eviction readiness|原补丁移植|`aebae8f8`|0|按 Role 实际 Pod 数校验完整性。历史版本布局由第 65 笔继续处理。|
|29|`05046f44` fix: recover roles stuck in deletion|适配移植|`54bd7b27`|2|复用删除目标和 API 列表，按 UID 保护受管 Pod，补队列重排。相关测试重复两轮。|
|30|`9ae5cb23` fix: prune stale deleting serving groups|适配移植|`7fb4ed93`|0|将原补丁直接删除 Store 的步骤改为复用现有清理流程，保留替换对象保护。|
|31|`4f2faccb` test: cover plugin lifecycle hook contract|原补丁移植|`174f6d7d`|0|验证 ServingGroup 删除回调顺序。|
|32|`a6ab75e4` test: mark deletion fixture as currently owned|适配移植|`2559b8d0`|0|已有 NewControllerRef。将重复字段改成对受管删除条件的断言。|
|33|`4aa3794f` chore: clarify autoscaler failed pod logging|已有对应实现|—|—|b96122b9 已按失败或终止原因记录跳过采集的日志，已不把普通重启当作跳过原因。|
|34|`4687cb8c` fix(modelserving): preserve workloads across revision hash changes|已有对应实现|—|—|社区 848fc9e7 用语义比较兼容历史哈希，当前跨版本比较探针通过。不要重新引入第二套 revision resolver。|
|35|`be051715` fix(modelserving): harden RoleRollingUpdate revision lifecycle|适配移植|`6c9b7de6`|4|保留社区版本解析器，恢复 Index 历史保留上限、稳定期清理与失败重试，覆盖历史恢复、并发创建和零副本。|
|36|`65c106b3` add pod.Spec validator|已有对应实现|—|—|社区 dea116f1 已提供 PodSpec 原生校验。合法 privileged 模板的例外单独移植 90。|
|37|`06898af9` fix(modelserving): enforce API validation and ignore inactive rollout budgets|保留目标行为|—|—|保留零副本时的预算格式校验及上限、双零豁免。正副本时仍校验生效的滚动预算。|
|38|`542713ce` add group pod ip plugin|适配移植|`6b3d61d6`|0|Pod IP 发现插件接入 BasePlugin，统一使用 GetRoleName。|
|39|`f15775e9` add pod-ranktable plugin|适配移植|`ee814633`|0|Pod 级 Ranktable 接入 BasePlugin。示例基线已包含。|
|40|`1997d916` handle ranktable on pod running rather then pod ready|适配移植|`6aac0cc2`|0|增加 Running 但未 Ready 的设备表回归用例。|
|41|`95b1fc6f` handle ranktable on pod deleting|适配移植|`1b31ceaa`|0|覆盖终止中、已删除两种状态，验证设备剔除。|
|42|`a89fbe4b` handle group ranktable|适配移植|`3beddbb0`|0|验证删除一个 Role 后组表仍包含其余实例。|
|43|`656cecf1` fix(plugins): adapt imported plugins to the production hook interface|适配移植|`d25a3b9e`|0|接入插件注册与 Hash Ready 回调，增加可选 OnPodTerminating 回调。验证 IP 列表及设备表，保留 UID 和组身份检查。|
|44|`47256577` fix(modelserving): retain Role history references in the rebuilt baseline|适配移植|`ca35858c`|1|保留社区引用收集路径，在版本已收敛且各实例引用完整时清理无引用版本。额外验证解除 Role 引用后的回收。|
|45|`7690148a` fix: preserve roles in outdated ServingGroups|已有对应实现|—|—|仍有真实成员的旧 ServingGroup 使用历史 Role 配置，已有 TestAppliedHistoryMissingRoleWithinServingGroup 等覆盖。完全无 Pod 时的选择单列 71。|

## 第 46–70 笔

|序号|原提交及标题|处理方式|移植后提交|冲突|处理依据与保留行为|
|---|---|---|---|---:|---|
|46|`46419b4e` fix(modelserving): preserve semantic revisions and recover missing history|适配移植|`62a8b91f`|10|沿用社区 collisionCount 处理版本名称冲突。补齐历史缺失时的变更证据、混合版本比较和状态回写校验。|
|47|`76b82dc1` fix(modelserving): preserve historical worker layouts during rollout|适配移植|`b401a25e`|2|沿用社区历史快照，按 Entry 识别实际 Worker 布局。|
|48|`b79232a2` fix(controller): exit manager on controller lifecycle failure|已有对应实现|—|—|pkg/controller/health.go 与 73148c8c 相同，controller.go:116–189 仍监督各控制器和选主退出。缓存同步取消用例 2/2 通过。|
|49|`469b1f4d` fix(modelserving): honor disabled and indefinite failure recovery|已有对应实现|—|—|静态 None 与无限宽限禁用已有 910feccc。终态 Failed 的内部例外按 87 处理，策略变化按 62。|
|50|`3064cb25` fix(modelserving): snapshot configuration and reject scheduler/plugin changes|后续替代或撤销|—|—|不可变插件和调度器检查已有，validator.go:131、719。额外持久化配置由 73 撤销，不恢复。|
|51|`fc5d7316` fix(modelserving): retire temporary surge without displacing healthy sparse replicas|已有对应实现|—|—|4b44de31 已区分有标记 surge 和稀疏正式副本。混合缩容及总预算的边界由 60、64 补。|
|52|`5dc755de` model-serving: make initialSync an atomic.Bool|已有对应实现|—|—|Controller 已用 atomic.Bool 标记 initialSync，社区对应 d9469215。|
|53|`3869acc4` fix(modelserving): complete rollouts with zero-replica Roles|已有对应实现|—|—|零副本 Role 不阻塞模板完成，当时的六个探针通过。全空容量是否算可用另见 79。|
|54|`abf40609` fix(modelserving): account for protected SG availability|适配移植|`395fe994`|2|受 partition 保护的实例也计入可用额度。|
|55|`1c28145e` fix(modelserving): preserve Ready capacity during coordinated rollover|适配移植|`7c81e5fb`|5|协调升级用同一轮成员观察，扣除正在删除的容量。|
|56|`833be298` fix(modelserving): isolate replacement lifecycles from stale events|适配移植|`2a832e96`|6|保留社区按 UID 删除，复核迟到事件和实际成员，插件与 PodGroup 删除校验归属。|
|57|`9341bba6` fix(modelserving): classify complete readiness without losing recovery state|适配移植|`b8d4c935`|4|完整创建与 Ready 分开记录，采用后续第 74 笔的内存方案。滚动预算路径通过统一状态更新入口发送 Role 事件。|
|58|`4bcaea65` fix(modelserving): revalidate rollout intent and finish scale down first|适配移植|`f1d89c0d`|1|执行缩容或删除前复核 UID 和 generation，等待正式副本缩容完成。|
|59|`060a58c6` fix(modelserving): budget partitioned Role replica changes per group|后续替代或撤销|—|—|组间分阶段伸缩受限逻辑由 71 改为独立伸缩，成员目标持久化由 72 撤销。当前跨组伸缩和故障不阻塞探针通过。|
|60|`541c6095` fix(modelserving): separate formal scale down from temporary surge|适配移植|`6331ad96`|2|显式缩容时单独选择正式副本，保留滚动所需的临时副本。|
|61|`8a293d6a` fix(modelserving): restore instance facts after restart|适配移植|`4825c59c`|3|冷启动时先登记故障 Pod 版本，不恢复已撤销的私有 ConfigMap。|
|62|`782221ca` fix(modelserving): revalidate and persist fault recovery state|适配移植|`8844929d`|4|宽限结束复核实时策略和成员身份，重启重新计时。|
|63|`59830a88` fix(modelserving): preserve completed rollout baseline|已有对应实现|—|—|金丝雀滚动保留最后完成版本基线，当前 CanaryKeepsLastCompletedBaseline 探针通过。后续多 Role 状态另见 81。|
|64|`edf1eeb9` fix(modelserving): unify rollout candidates and deletion budgets|适配移植|`639dd1c8`|8|临时副本交给滚动阶段统一计费，测试覆盖两个阶段的实际 DELETE。|
|65|`92e1b3c3` fix(modelserving): evaluate eviction with applied layouts|适配移植|`4432f85e`|3|Index 驱逐与 tracker 释放依据实际历史布局，保留 Hash 预留和 dry-run。|
|66|`fab66d20` fix(modelserving): order group replacement before expansion|适配移植|`3bd60af1`|1|先选整组替换对象，未选中的实例继续独立扩容。|
|67|`cb5f36ae` fix(modelserving): converge deletion from current facts|适配移植|`2154903f`|8|Pod 删除请求成功后再删 PodGroup，原成员消失后按明确归属和版本恢复替换成员。|
|68|`81fa9ffe` fix(modelserving): coordinate rollout by actual version capacity|已有对应实现|—|—|role_rolling_update_coordinator.go:957、995 有末轮推进，coordination_partition.go:87 校验共同名义比例。当前已按实际容量协调。|
|69|`1b717e15` fix(modelserving): honor Role partitions when creating groups|适配移植|`7bcbb2e6`|2|新建 ServingGroup 时分别按 Role 分区选版，PodGroup 使用对应 Worker 布局。|
|70|`eb2dae39` fix(modelserving): converge empty group member scaling|后续替代或撤销|—|—|空成员的持久化目标和临时身份被 71、72、79 改写。保留独立伸缩、待终止成员退出的最终验收，见 71、79、80。|

## 第 71–84 笔

|序号|原提交及标题|处理方式|移植后提交|冲突|处理依据与保留行为|
|---|---|---|---|---:|---|
|71|`b1e243ad` fix(model-serving): scale role replicas independently across groups|适配移植|`b0fca457`|5|保留已有实例历史版本。无历史证据的新实例按分区选版。各 ServingGroup 独立伸缩，不能因其他组尚未就绪而阻塞。|
|72|`3c431be2` fix(modelserving): remove private member state ConfigMap|后续替代或撤销|—|—|当前不存在待删除的私有成员 ConfigMap。不可整笔照搬删除补丁。其余最终要求分别落实到 57、62、71、74、80 并核对状态更新。|
|73|`afab4488` fix(modelserving): remove immutable configuration revision baselines|后续替代或撤销|—|—|50 的私有配置基线未引入，撤销补丁无需重放。不可变更新校验保留。|
|74|`e299cfda` fix(modelserving): keep role creation completion in memory|适配移植|`162a6ef3`|4|完整创建后按进程内成员证据区分故障与创建中缺员。|
|75|`16e9ea96` fix(controller): include expanded formal roles in coordinated rollout|已有对应实现|—|—|stableRolePopulationInRound 已纳入新增正式 Role，排除标记 surge，保留当前实际观测和协调器。|
|76|`a8e121cd` fix(model-serving): fence ranktable lifecycle and resolve applied layouts|适配移植|`aa3113ce`|1|按实际版本维护 Ranktable，历史读取和驱逐校验 ModelServing UID。|
|77|`aa8181f9` fix(model-serving): skip unannotated ranktable participants|适配移植|`273bf7d5`|0|未注解成员不参与通信表计算，补齐注解后刷新。测试使用插件链，隔离异步 Event，Hash 只读断言另复跑 50 次。|
|78|`0d28a680` fix(modelserving): finish orphaned role deletion plans|适配移植|`88c4f2e5`|3|Role 或所属 ServingGroup 记录消失后，仅继续清理原 UID 集合，保留替代 Pod。|
|79|`be08d8de` fix(modelserving): project empty capacity without applied identities|适配移植|`d49cf48d`|4|全部 Role 主动缩零后不保留空 ServingGroup 身份，availableReplicas 显示 0。重新扩容按 partition 选版。|
|80|`88bbb316` fix(modelserving): retire completed zero-scale groups promptly|适配移植|`def16e6e`|3|等待原成员及删除任务完成，清理 PodGroup、插件和 Store。处理回调晚于再扩容的情况。|
|81|`5ff93640` fix(modelserving): settle partitioned Role rollout status|适配移植|`20ee8341`|2|Role 滚动升级按实际可更新范围判断停止，保留历史版本和全量副本计数。|
|82|`04f6ca0d` fix(modelserving): stage dependency-gated expansion gang requirements|已有对应实现|—|—|role_coordinated_expansion.go:82 已有 stageCoordinatedExpansionGang。保留社区依赖检查和按阶段计算调度要求。|
|83|`3e892007` fix(model-serving): mount ranktables before device annotations|原补丁移植|`f74a185b`|0|设备注解到达前挂载 Ranktable，补齐后更新通信成员。|
|84|`cf918f17` fix(modelserving): restore scoped deletion lifecycle|适配移植|`7adafa0e`|5|删除前标记原始 Pod 集合，按 UID 恢复删除任务，保护同名替换和无关实例。|

## 第 85–92 笔

|序号|原提交及标题|处理方式|移植后提交|冲突|处理依据与保留行为|
|---|---|---|---|---:|---|
|85|`51c906a1` fix(modelserving): decouple Pod notifications from lifecycle locking|适配移植|`e31cb86b`|8|恢复故障计时、创建回执、Pod 通知解耦和插件顺序，保留 Hash 队列。按 UID 保护同名新 Pod，旧成员仍在时也忽略过期删除事件。同名新 UID 已存在时，不让旧通知触发二次恢复。已回收且无剩余成员的 Role 释放补建阻塞。有同实例成员时，先按现场恢复缺失的 Store 记录，再按 UID 清理。|
|86|`41207294` fix(modelserving): skip semantically unchanged PodGroup updates|已有对应实现|—|—|PodGroup 更新前已用 Semantic.DeepEqual 比较完整 Spec，社区对应 2433fcd0。第 04 笔接入拓扑配置后继续沿用。|
|87|`a36c082f` fix(modelserving): handle failed pod when recovery policy is none|适配移植|`5523810b`|7|None 策略仅补建终态 Failed Pod，保留宽限期及禁用语义。|
|88|`c488198a` feat(controller): guard ModelServing rollouts on release-1.0|适配移植|`a839d986`|1|Index 和 Hash 恢复 Rollout Guard，允许独立调整副本数。|
|89|`90f95ae0` fix(modelserving): report rollout protection in status|适配移植|`135ebbf6`|3|恢复 RolloutBlocked 条件及 Index 版本检查。|
|90|`b1a85ee6` fix(webhook): allow valid privileged pod templates|适配移植|`789078b2`|0|允许合法特权模板，复用本分支准入测试辅助函数。原测试引用缺失的 admitContract，改用本分支的 admitPlugins 验证创建和更新。|
|91|`b3e0255b` feat: support maxUnavailable for eviction protection|适配移植|`d0c7edcc`|2|复用社区 maxUnavailable，仅在更新校验时兼容未变的 minAvailable 和 roleMinAvailable。新建及改成越界值仍拒绝，校验副本不改写存储值。Hash 调谐允许缩容后保留高于当前副本数的旧驱逐下限，继续校验格式、互斥和负数。|
|92|`73148c8c` fix(modelserving): allow scale-to-zero with retained partitions|适配移植|`0886ed85`|6|保留既有 partition，缩零清理普通和 surge 实例，忽略已回收零副本 Role 的迟到删除通知。正副本数时仍拒绝新设越界值，零副本沿用社区豁免。|
