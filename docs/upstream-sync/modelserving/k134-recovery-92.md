# K134 第二阶段移植记录

**移植前必读**　[Kind 验证与未合入的修复建议](k134-kind-validation.md)。已推送代码的主套件 51 项通过、5 项失败，另有驱逐下限问题。请把这四项列入内网复核清单。

在 `codex/production-1.0-ms-hash-k134` 上逐笔核对了 92 笔历史提交，恢复 53 笔，跳过 39 笔。每笔恢复单独提交。下表按原提交顺序排列，编号始终指向同一笔内部历史。提交数不能用来推算独立缺陷数。

## 给内网 AI 的执行说明

1. 先按[内网任务书](k134-cherry-pick.md)确认第一阶段已完成。对照保存在内网的对齐前版本，补列本参考分支缺失的内部改动。已完成第二阶段的分支只查差异，避免重复应用。
2. 读取[完整 CSV](k134-recovery-92.csv)，按序号逐行处理。原始 SHA 用于追溯问题和测试。具备同一 Index 和 Hash 基线时，优先检查并移植 **移植后 SHA**。例如第 02 笔原提交为 `db03bc74`，适配后为 `e8f1b836`。二者只选一份。跳过行的移植后 SHA 为空，检查内网等价路径再决定是否跳过。
3. 只在目标仍缺对应行为时执行下列操作。冲突时保留目标的身份管理、版本解析和生命周期入口，按本表补具体行为。每次验证后登记内网新 SHA、冲突解决和测试结果。发现新的产品语义冲突时先列明场景和差异，交由负责人决策。
4. 迁移至已含 Hash 的 v1.2.0 时，再按最新基线复核每一行。内部专有能力继续保留。通用修复先复现，目标已修则记录证据后跳过。CSV 中的社区 SHA 和 PR 候选只用于定位，未核对未来版本，也未提交 PR。

```bash
# 示例仅对应第 02 笔，先确认当前工作区干净且已获取参考分支
git show --stat db03bc74
git show e8f1b836
git cherry-pick -x e8f1b836
git diff --check HEAD^ HEAD
go test -count=1 ./pkg/model-serving-controller/... ./cmd/kthena-controller-manager/...
```

## 范围和证据

- 原始 92 笔来自 `54527931..73148c8c` 第一父链。第一阶段采用社区快照 `09aec0f1`，集成 Hash 到 `9c1df837`，随后 `5dee2de0` 仅增加任务书。
- 第二阶段代码范围为 `5dee2de0..57bc354c`，含 53 笔。之后的 `c32db1ce` 合并远端任务书，未改代码。不要把第一阶段、文档和合并提交计入恢复笔数。
- 逐笔以实际移植前 HEAD 复演三方合并。38 笔有冲突，11 笔无冲突但结果树经过调整，4 笔原样应用。跳过的 39 笔中 29 笔已有对应实现，6 笔被后续替代或撤销，2 笔属于基线或生成物差异，2 笔按决策保留目标行为。
- “冲突”列是复演时冲突文件数，空缺用横线表示，不能解释为零冲突。可用 `git merge-tree --write-tree --name-only --no-messages --merge-base=<原始SHA>^ <处理前HEAD> <原始SHA>` 复核。原样应用表示结果树与移植后提交相同。冲突路径与最后实际修改的文件可能不同。
- CSV 含完整 SHA、两类路径、测试和社区线索，多值以 ` | ` 分隔。测试包来自本次移植的通过日志，新增测试函数只列补丁新加的顶层测试。跳过项不推定单独跑过测试。源码行号可能漂移，优先按函数或字段检索。

## 跨提交的取舍

- **对象归属与恢复**（27、56、67、78、84、85、87）按 UID 保护替代实例，迟到的旧事件不能误删新成员。None 策略对终态 Failed Pod 的处理还要遵守禁用和宽限期配置。
- **版本与伸缩**（35、44、46、47、69、71、79–81）保留社区碰撞计数和历史解析。已有实例按已应用版本恢复，缺少历史证据的新实例按分区选版。全部 Role 缩零时释放空身份，可用副本数为 0。
- **成员持久化**（50、57、59、70、72–74）后续提交撤销的私有 ConfigMap 不再引入。不可变校验、创建完成证据和清理时序分别核对。
- **预算与准入**（37、54、55、60、64、91、92）区分滚动预算和驱逐保护。以 5 副本、partition 为 3 为例，缩到 2、0 再回到 2 保留 3。正副本时新建 2 副本或主动修改成超出 2 的值仍拒绝。零副本延续原有校验豁免。
- **内部能力**（02、21–23、38–43、76、77、83、88、89）复核插件注册、回调、模板和实际挂载。Rollout Guard 阻挡模板更新时仍允许单独调整副本数，同时检查 RolloutBlocked 条件。


## 第 01–26 笔

|序号|原提交及标题|处理方式|移植后提交|冲突|处理依据与保留行为|
|---|---|---|---|---:|---|
|01|[3df62aea](https://github.com/haoeeeee/kthena/commit/3df62aea877779e262419bbe62e0265f0d4399b3) feat: add plugin-owned headless service lifecycle|已有对应实现|—|—|Headless Service 已由插件管理，社区 80096a02、87c71b98 已覆盖按 Role 创建和归属检查。移除插件后的遗留 Service 另随 06、67 验证，避免引入旧接口。|
|02|[db03bc74](https://github.com/haoeeeee/kthena/commit/db03bc74e676e955871123bc0c90f9e78730372a) feat: add ranktable plugin|适配移植|[e8f1b836](https://github.com/haoeeeee/kthena/commit/e8f1b836531be4ccc4385125aaf7feefd5930e7a)|10|复用已有示例和 RBAC，接入 Ranktable 校验、模板监听和可选回调。|
|03|[9f3a70c3](https://github.com/haoeeeee/kthena/commit/9f3a70c3de8eda6396e473beccbb2d94674346d4) feat: add ModelServing eviction protection|已有对应实现|—|—|驱逐保护和准入已有 ebaa6d8c。完整成员检查归 28、65，预算边界归 91。|
|04|[ebb38264](https://github.com/haoeeeee/kthena/commit/ebb38264cb33cc86c37123570df38773ebcb8880) feat: add ModelServing topology affinity|适配移植|[896a66d2](https://github.com/haoeeeee/kthena/commit/896a66d20de544f2f9394383f8764c2c7e06d093)|9|复用现有 API 和 CRD，在 Index 和 Hash 的 PodGroup 管理中补拓扑配置和校验。|
|05|[ac0bba42](https://github.com/haoeeeee/kthena/commit/ac0bba42ee8280e2ed1e65645adb0981c4861015) style: normalize ranktable plugin formatting|原补丁移植|[64b7f68a](https://github.com/haoeeeee/kthena/commit/64b7f68a0e38bf7d9872ffa59b109d78515ff0a1)|0|沿用原提交的格式调整。|
|06|[4c0aa5d6](https://github.com/haoeeeee/kthena/commit/4c0aa5d64579e3a6e74679b16176bd3217048e4d) fix: integrate production plugin deletion lifecycle|适配移植|[55200698](https://github.com/haoeeeee/kthena/commit/55200698899e1ece1df21e6fdda3537b6e3bc874)|1|保留工作队列清理与 UID 校验，接入 ServingGroup 删除回调。|
|07|[d111f4e8](https://github.com/haoeeeee/kthena/commit/d111f4e8f909366b8a341c7a32bb08ed46701be4) chore: refresh generated CRD documentation|基线或生成物差异|—|—|仅刷新 CRD 文档。用本分支的生成器跟随对应 API 产出，避免覆盖 Hash 字段。|
|08|[d025e9df](https://github.com/haoeeeee/kthena/commit/d025e9df21aa98cadd7b7c3afd410144806ade1d) support servingGroup maxSurge|已有对应实现|—|—|ServingGroup maxSurge 已由 1848618d 提供。临时容量与显式缩容的组合留给 60、64。|
|09|[35852084](https://github.com/haoeeeee/kthena/commit/35852084bbb660e8d0643cad5d71b78e1a29f267) update|已有对应实现|—|—|与 cd3c4610 补丁等价。保护实例的预算后续修复仍需 54、55。|
|10|[8c6d3465](https://github.com/haoeeeee/kthena/commit/8c6d3465035b87d1f440953a38673f9a88444aa0) support role maxSurge|已有对应实现|—|—|Role maxSurge 已由 b6649a3d 提供，当前有 Role surge 创建和回收逻辑。|
|11|[1fa88fa8](https://github.com/haoeeeee/kthena/commit/1fa88fa8ae6ec4db1d2634a07cc2d8cf0c36b627) add servingGroup and role maxSurge e2e test|已有对应实现|—|—|对应 33ba9e9c，已有两层 maxSurge E2E。|
|12|[964bd1be](https://github.com/haoeeeee/kthena/commit/964bd1be82f477c2efc1945af870161f6dfb52fc) fix e2e error|已有对应实现|—|—|对应 755ff04a，独立三方预演也为空。|
|13|[f0d390fa](https://github.com/haoeeeee/kthena/commit/f0d390facf04cf71e7df73b694a6dafc5d99089a) fixed by comments|已有对应实现|—|—|对应 12a29fbf。保留当前稀疏序号和版本处理。|
|14|[81743451](https://github.com/haoeeeee/kthena/commit/81743451ac070ab0064d9bd4c649fbcb2147df79) update modelserving status|已有对应实现|—|—|对应 0be9634a。这里是基础状态计算，不能替代 81 的 partition 收敛修复。|
|15|[a2929656](https://github.com/haoeeeee/kthena/commit/a2929656d5a6b60be43916071ee4048a1a8e832f) fix: adapt maxSurge to the production baseline|基线或生成物差异|—|—|原为向旧 production 回移 maxSurge 调整测试与文档。当前已使用上游实现，不移植旧基线差异。|
|16|[c3dd6ab5](https://github.com/haoeeeee/kthena/commit/c3dd6ab5806b047c6dcf3853d07f08ab166cfaa8) feat: support coordinated proportional Role rolling updates|已有对应实现|—|—|社区 09e67b12 已有比例协调滚动，保留现有协调器，见 68、75、82。|
|17|[0649cde3](https://github.com/haoeeeee/kthena/commit/0649cde3e5b2046cf5d48e12160df1236efa8eb5) test: cover coordinated Role rollout with maxSurge|适配移植|[c7bfc762](https://github.com/haoeeeee/kthena/commit/c7bfc762639dc6b13030629304a038ab0d952874)|0|补齐 ControllerRevision 和实际 Pod，适配协调滚动测试。|
|18|[6285e8ca](https://github.com/haoeeeee/kthena/commit/6285e8ca0e17186b71c77a16d67047441abb1f94) fix check role ready function|已有对应实现|—|—|受保护旧组按已应用版本判 Ready。当前 appliedRoleTemplate 和历史布局测试已有对应，新增组问题归 69。|
|19|[32d4e830](https://github.com/haoeeeee/kthena/commit/32d4e83045c438465baa78a547364856dbe150f1) Enhance panic protection|已有对应实现|—|—|roleReplicas 在 replicas 为空时提供默认值，当前 NilRoleReplicas 探针通过。保留新实现。|
|20|[9ed1f4a5](https://github.com/haoeeeee/kthena/commit/9ed1f4a5d5786a44ade970ba8c14c845e2d60a24) fix: reconcile partition-protected Role readiness and replicas|已有对应实现|—|—|已有组受 partition 保护时沿用历史模板，数量按当前目标处理。不要覆盖社区历史解析。完全无成员见 71，新建组见 69。|
|21|[1bc654c3](https://github.com/haoeeeee/kthena/commit/1bc654c3ecde260bfd5f7e2ff72292d8933de174) fix: update ranktable when pods start running|适配移植|[278c72c2](https://github.com/haoeeeee/kthena/commit/278c72c21993d664e8327c836faada8758234a11)|5|Index 和 Hash 接入可选 Running 回调。|
|22|[199592a8](https://github.com/haoeeeee/kthena/commit/199592a8dab387b9068674bda328bfd196814690) fix: refresh ranktable after pod deletion|适配移植|[8c871016](https://github.com/haoeeeee/kthena/commit/8c87101665a6a23da803f8483ea161f4196f8280)|2|复用事件通知逻辑，接入可选 Delete 回调。|
|23|[f77c93d4](https://github.com/haoeeeee/kthena/commit/f77c93d4b28d0977011ceaebfb8688bf0d6b3940) fix: refresh group ranktable after role deletion|适配移植|[b796f579](https://github.com/haoeeeee/kthena/commit/b796f5793b689508889a03567eb3eef0359d3784)|1|复用已有 Role 清理回调与 PodLister，刷新 Group 级 Ranktable。|
|24|[0dff47b9](https://github.com/haoeeeee/kthena/commit/0dff47b9743e1d1c9e5c10995d8b3352dcfb2dde) fix: collect metrics from recovered restarted pods|已有对应实现|—|—|b96122b9 已按新指标采集路径保留恢复 Ready 后继续采集的行为，避免重复修改 Autoscaler。|
|25|[97c7a562](https://github.com/haoeeeee/kthena/commit/97c7a562672a7b4b4faa2a7a45b2caddb1877e57) fix: clamp percentage maxUnavailable to one|后续替代或撤销|—|—|百分比预算最少为一的中间规则已被后续预算语义替代。不能直接改回早期取整规则，零副本见 37。|
|26|[157c110b](https://github.com/haoeeeee/kthena/commit/157c110b7727e7bb8acbe9f22cd902b49cb15972) refactor: use Kubernetes sets in controllers|已有对应实现|—|—|Controller 和 Router 已使用 Kubernetes sets，社区 a97b1291、22863ecd 有对应。无需重复改全仓依赖。|

## 第 27–45 笔

|序号|原提交及标题|处理方式|移植后提交|冲突|处理依据与保留行为|
|---|---|---|---|---:|---|
|27|[3e0e5338](https://github.com/haoeeeee/kthena/commit/3e0e53386323cf73c7919a47cb005477a6b2308f) fix: recreate orphaned model serving pods|保留目标行为|—|—|保留 OwnerReference 保护。不能仅凭同名和标签删除其他归属或无主的 Pod。|
|28|[76c9e6d3](https://github.com/haoeeeee/kthena/commit/76c9e6d35d56c04dc3ebe8d9736f4d919100e23d) fix: require complete roles for eviction readiness|原补丁移植|[8013e3d0](https://github.com/haoeeeee/kthena/commit/8013e3d03b6dedabcd4befbe217c1001eeda08b3)|0|按 Role 实际 Pod 数校验完整性。历史版本布局由第 65 笔继续处理。|
|29|[05046f44](https://github.com/haoeeeee/kthena/commit/05046f44834dc7e439fd62af0f8d47e9d6f9e7de) fix: recover roles stuck in deletion|适配移植|[6bec72de](https://github.com/haoeeeee/kthena/commit/6bec72de10f342df4d39db05d451ee9afe8ccab7)|2|复用删除目标和 API 列表，按 UID 保护受管 Pod，补队列重排。相关测试重复两轮。|
|30|[9ae5cb23](https://github.com/haoeeeee/kthena/commit/9ae5cb233a013fb0166b0e22445318a011535691) fix: prune stale deleting serving groups|适配移植|[25be879a](https://github.com/haoeeeee/kthena/commit/25be879a9b3cb62d388e848562b4068eb0b5e714)|0|将原补丁直接删除 Store 的步骤改为复用现有清理流程，保留替换对象保护。|
|31|[4f2faccb](https://github.com/haoeeeee/kthena/commit/4f2faccba1ad3235e76a71072b0246aa399b813e) test: cover plugin lifecycle hook contract|原补丁移植|[fd7a4476](https://github.com/haoeeeee/kthena/commit/fd7a447643f1ead39656aad2bf4255dbed941748)|0|验证 ServingGroup 删除回调顺序。|
|32|[a6ab75e4](https://github.com/haoeeeee/kthena/commit/a6ab75e456cd02df4b86fb8891d291a43c2c842c) test: mark deletion fixture as currently owned|适配移植|[9773e24b](https://github.com/haoeeeee/kthena/commit/9773e24ba7ecf79aa48f30159da013a0773e59ec)|0|已有 NewControllerRef。将重复字段改成对受管删除条件的断言。|
|33|[4aa3794f](https://github.com/haoeeeee/kthena/commit/4aa3794f514a1cd85e1a85c50b0d8ec1773c3c05) chore: clarify autoscaler failed pod logging|已有对应实现|—|—|b96122b9 已按失败或终止原因记录跳过采集的日志，已不把普通重启当作跳过原因。|
|34|[4687cb8c](https://github.com/haoeeeee/kthena/commit/4687cb8c0aef31a93d5aca3841ea2931a9653271) fix(modelserving): preserve workloads across revision hash changes|已有对应实现|—|—|社区 848fc9e7 用语义比较兼容历史哈希，当前跨版本比较探针通过。不要重新引入第二套 revision resolver。|
|35|[be051715](https://github.com/haoeeeee/kthena/commit/be051715347b4d885be7f44597f5c5aeeea828e9) fix(modelserving): harden RoleRollingUpdate revision lifecycle|适配移植|[67087a7a](https://github.com/haoeeeee/kthena/commit/67087a7a8ec0e74f44b5cf8c6c19d4d30c579c70)|4|保留社区版本解析器，恢复 Index 历史保留上限、稳定期清理与失败重试，覆盖历史恢复、并发创建和零副本。|
|36|[65c106b3](https://github.com/haoeeeee/kthena/commit/65c106b38d28af778ab06ed09844d1f887529ab7) add pod.Spec validator|已有对应实现|—|—|社区 dea116f1 已提供 PodSpec 原生校验。合法 privileged 模板的例外单独移植 90。|
|37|[06898af9](https://github.com/haoeeeee/kthena/commit/06898af994877f02d55ef68f811d385ab9b18a80) fix(modelserving): enforce API validation and ignore inactive rollout budgets|保留目标行为|—|—|保留零副本时的预算格式校验及上限、双零豁免。正副本时仍校验生效的滚动预算。|
|38|[542713ce](https://github.com/haoeeeee/kthena/commit/542713cee32496a1cd551826657e1d7ca9cc98ed) add group pod ip plugin|适配移植|[9c870566](https://github.com/haoeeeee/kthena/commit/9c87056664f5a6234d3bf45ec1c046f5e8fb2feb)|0|Pod IP 发现插件接入 BasePlugin，统一使用 GetRoleName。|
|39|[f15775e9](https://github.com/haoeeeee/kthena/commit/f15775e92d46e705c87c71920ffe65f13ec95fcd) add pod-ranktable plugin|适配移植|[8d7c9e2c](https://github.com/haoeeeee/kthena/commit/8d7c9e2cc8224ec264d48485b091395b7d80e33c)|0|Pod 级 Ranktable 接入 BasePlugin。示例基线已包含。|
|40|[1997d916](https://github.com/haoeeeee/kthena/commit/1997d9168da42540ec7ac6c5af48cbad81b58478) handle ranktable on pod running rather then pod ready|适配移植|[1843c4b4](https://github.com/haoeeeee/kthena/commit/1843c4b4dce01ffed1ae66d69335b4a6ac992420)|0|增加 Running 但未 Ready 的设备表回归用例。|
|41|[95b1fc6f](https://github.com/haoeeeee/kthena/commit/95b1fc6f60a4b24c81f36749c542ca81960407a8) handle ranktable on pod deleting|适配移植|[8f603a53](https://github.com/haoeeeee/kthena/commit/8f603a53d223f619f18c8e25a2de4ba011810ace)|0|覆盖终止中、已删除两种状态，验证设备剔除。|
|42|[a89fbe4b](https://github.com/haoeeeee/kthena/commit/a89fbe4b1c28e0d895f83f16da0614856270b870) handle group ranktable|适配移植|[b9e38db4](https://github.com/haoeeeee/kthena/commit/b9e38db45809ae6a8ee4a48f2f6df864c2286c14)|0|验证删除一个 Role 后组表仍包含其余实例。|
|43|[656cecf1](https://github.com/haoeeeee/kthena/commit/656cecf1ea82a4da5a4e7a48f60d24ba38171e82) fix(plugins): adapt imported plugins to the production hook interface|适配移植|[936c6f06](https://github.com/haoeeeee/kthena/commit/936c6f0645e84ea6dbe9a505c8b3e1acff36cfc1)|0|接入插件注册与 Hash Ready 回调，增加可选 OnPodTerminating 回调。验证 IP 列表及设备表，保留 UID 和组身份检查。|
|44|[47256577](https://github.com/haoeeeee/kthena/commit/472565772197705aab79ebe290d6f2f4b4474a53) fix(modelserving): retain Role history references in the rebuilt baseline|适配移植|[1acb6cd6](https://github.com/haoeeeee/kthena/commit/1acb6cd62f3fe9b3bff66dff7fe12587c9c883c3)|1|保留社区引用收集路径，在版本已收敛且各实例引用完整时清理无引用版本。额外验证解除 Role 引用后的回收。|
|45|[7690148a](https://github.com/haoeeeee/kthena/commit/7690148a3d5ebce06e35b0b827028a01748c2bf0) fix: preserve roles in outdated ServingGroups|已有对应实现|—|—|仍有真实成员的旧 ServingGroup 使用历史 Role 配置，已有 TestAppliedHistoryMissingRoleWithinServingGroup 等覆盖。完全无 Pod 时的选择单列 71。|

## 第 46–70 笔

|序号|原提交及标题|处理方式|移植后提交|冲突|处理依据与保留行为|
|---|---|---|---|---:|---|
|46|[46419b4e](https://github.com/haoeeeee/kthena/commit/46419b4eed7f51175034dc80555d9084c94298f9) fix(modelserving): preserve semantic revisions and recover missing history|适配移植|[0257a142](https://github.com/haoeeeee/kthena/commit/0257a1429d4e921125c86b4d5a46acbd0cb7a96a)|10|沿用社区 collisionCount 处理版本名称冲突。补齐历史缺失时的变更证据、混合版本比较和状态回写校验。|
|47|[76b82dc1](https://github.com/haoeeeee/kthena/commit/76b82dc1200565cad5a6239de6cbf8493ac53370) fix(modelserving): preserve historical worker layouts during rollout|适配移植|[53c3d77b](https://github.com/haoeeeee/kthena/commit/53c3d77be9a628cdb6d6e961677e16f97b2a43b7)|2|沿用社区历史快照，按 Entry 识别实际 Worker 布局。|
|48|[b79232a2](https://github.com/haoeeeee/kthena/commit/b79232a2eed17c3315a0922f46db1e200feb9877) fix(controller): exit manager on controller lifecycle failure|已有对应实现|—|—|pkg/controller/health.go 与 73148c8c 相同，controller.go:116–189 仍监督各控制器和选主退出。缓存同步取消用例 2/2 通过。|
|49|[469b1f4d](https://github.com/haoeeeee/kthena/commit/469b1f4dbaa206826867cb4efde41a78f0106d5a) fix(modelserving): honor disabled and indefinite failure recovery|已有对应实现|—|—|静态 None 与无限宽限禁用已有 910feccc。终态 Failed 的内部例外按 87 处理，策略变化按 62。|
|50|[3064cb25](https://github.com/haoeeeee/kthena/commit/3064cb25255f406d9d3533cc9cc2d85506e4d1a1) fix(modelserving): snapshot configuration and reject scheduler/plugin changes|后续替代或撤销|—|—|不可变插件和调度器检查已有，validator.go:131、719。额外持久化配置由 73 撤销，不恢复。|
|51|[fc5d7316](https://github.com/haoeeeee/kthena/commit/fc5d7316b4526f98518168230f202f1cc68e299e) fix(modelserving): retire temporary surge without displacing healthy sparse replicas|已有对应实现|—|—|4b44de31 已区分有标记 surge 和稀疏正式副本。混合缩容及总预算的边界由 60、64 补。|
|52|[5dc755de](https://github.com/haoeeeee/kthena/commit/5dc755de7b024948395c66d0414926a74ee0fd5e) model-serving: make initialSync an atomic.Bool|已有对应实现|—|—|Controller 已用 atomic.Bool 标记 initialSync，社区对应 d9469215。|
|53|[3869acc4](https://github.com/haoeeeee/kthena/commit/3869acc498a86eeb63ec423d73a50b7cef329bf5) fix(modelserving): complete rollouts with zero-replica Roles|已有对应实现|—|—|零副本 Role 不阻塞模板完成，当时的六个探针通过。全空容量是否算可用另见 79。|
|54|[abf40609](https://github.com/haoeeeee/kthena/commit/abf406092507e1de696492afda95b34b820b0fc2) fix(modelserving): account for protected SG availability|适配移植|[31e0dcd5](https://github.com/haoeeeee/kthena/commit/31e0dcd5e9edad466685c6c601ad0a5ef41de91e)|2|受 partition 保护的实例也计入可用额度。|
|55|[1c28145e](https://github.com/haoeeeee/kthena/commit/1c28145e275c9a5c720f6b5858ec4b85a3b086c8) fix(modelserving): preserve Ready capacity during coordinated rollover|适配移植|[28a729dc](https://github.com/haoeeeee/kthena/commit/28a729dccd93d9c4eff6099d256d3cb3ac957ac5)|5|协调升级用同一轮成员观察，扣除正在删除的容量。|
|56|[833be298](https://github.com/haoeeeee/kthena/commit/833be2989ddda3a92a9b624ee809228d05afecc2) fix(modelserving): isolate replacement lifecycles from stale events|适配移植|[b6dbb56c](https://github.com/haoeeeee/kthena/commit/b6dbb56cc30622069fed02ad7fe99c8640d2bdc2)|6|保留社区按 UID 删除，复核迟到事件和实际成员，插件与 PodGroup 删除校验归属。|
|57|[9341bba6](https://github.com/haoeeeee/kthena/commit/9341bba63d75129b634d96ab377fab3b5410fff7) fix(modelserving): classify complete readiness without losing recovery state|适配移植|[0fadd91b](https://github.com/haoeeeee/kthena/commit/0fadd91b9f2602c725b731d531a3bc72bffc9c11)|4|完整创建与 Ready 分开记录，采用后续第 74 笔的内存方案。|
|58|[4bcaea65](https://github.com/haoeeeee/kthena/commit/4bcaea651d5c3d4f3cd84f7145f543e4c0a0b154) fix(modelserving): revalidate rollout intent and finish scale down first|适配移植|[36ac1b7b](https://github.com/haoeeeee/kthena/commit/36ac1b7b2d779304653836e4aace46e5a21b880d)|1|执行缩容或删除前复核 UID 和 generation，等待正式副本缩容完成。|
|59|[060a58c6](https://github.com/haoeeeee/kthena/commit/060a58c67809be8d0de13b02bd121f5e315c03a1) fix(modelserving): budget partitioned Role replica changes per group|后续替代或撤销|—|—|组间分阶段伸缩受限逻辑由 71 改为独立伸缩，成员目标持久化由 72 撤销。当前跨组伸缩和故障不阻塞探针通过。|
|60|[541c6095](https://github.com/haoeeeee/kthena/commit/541c6095cea3b63c9530e768793787537bb8281c) fix(modelserving): separate formal scale down from temporary surge|适配移植|[fb8a65e9](https://github.com/haoeeeee/kthena/commit/fb8a65e9d81fa76f4bf42e06a3f1558ded9754b0)|2|显式缩容时单独选择正式副本，保留滚动所需的临时副本。|
|61|[8a293d6a](https://github.com/haoeeeee/kthena/commit/8a293d6a4a80378dbcdf97da1f47af17d004bac1) fix(modelserving): restore instance facts after restart|适配移植|[009c6975](https://github.com/haoeeeee/kthena/commit/009c6975a413d9727401e93e2f75a9a1307d2ca0)|3|冷启动时先登记故障 Pod 版本，不恢复已撤销的私有 ConfigMap。|
|62|[782221ca](https://github.com/haoeeeee/kthena/commit/782221ca361abf010752e61c43d81ce2a693176f) fix(modelserving): revalidate and persist fault recovery state|适配移植|[c022526a](https://github.com/haoeeeee/kthena/commit/c022526a5b4a4b1211a9db074a9dd5b76dc723d3)|4|宽限结束复核实时策略和成员身份，重启重新计时。|
|63|[59830a88](https://github.com/haoeeeee/kthena/commit/59830a889322bf5da0e07fd0cb7963e2d7d0a129) fix(modelserving): preserve completed rollout baseline|已有对应实现|—|—|金丝雀滚动保留最后完成版本基线，当前 CanaryKeepsLastCompletedBaseline 探针通过。后续多 Role 状态另见 81。|
|64|[edf1eeb9](https://github.com/haoeeeee/kthena/commit/edf1eeb92399a8c81edc689c2082060216c07ddd) fix(modelserving): unify rollout candidates and deletion budgets|适配移植|[84b1b363](https://github.com/haoeeeee/kthena/commit/84b1b363a5cb9fc90a7db8e64ed137bafaef698a)|8|临时副本交给滚动阶段统一计费，测试覆盖两个阶段的实际 DELETE。|
|65|[92e1b3c3](https://github.com/haoeeeee/kthena/commit/92e1b3c33da08994e217dc9d7cc43991ce11be90) fix(modelserving): evaluate eviction with applied layouts|适配移植|[53c28c32](https://github.com/haoeeeee/kthena/commit/53c28c32096ed5ef20aa4245d5cce5dcb315cd61)|3|Index 驱逐与 tracker 释放依据实际历史布局，保留 Hash 预留和 dry-run。|
|66|[fab66d20](https://github.com/haoeeeee/kthena/commit/fab66d201bfe8d2bb5ac4e9f7e8f9025f229d491) fix(modelserving): order group replacement before expansion|适配移植|[797dcfe7](https://github.com/haoeeeee/kthena/commit/797dcfe72686dd4cd45ba4287bf54b920dd32f76)|1|先选整组替换对象，未选中的实例继续独立扩容。|
|67|[cb5f36ae](https://github.com/haoeeeee/kthena/commit/cb5f36aeccdf56df6d1d171b629cc25dd59d04d4) fix(modelserving): converge deletion from current facts|适配移植|[82bd3d69](https://github.com/haoeeeee/kthena/commit/82bd3d69685a4b79d3786376ec1b9a339859fcce)|8|Pod 删除请求成功后再删 PodGroup，原成员消失后按明确归属和版本恢复替换成员。|
|68|[81fa9ffe](https://github.com/haoeeeee/kthena/commit/81fa9ffe0125f8ed8f4c6d77c7a017bb812991d8) fix(modelserving): coordinate rollout by actual version capacity|已有对应实现|—|—|role_rolling_update_coordinator.go:957、995 有末轮推进，coordination_partition.go:87 校验共同名义比例。当前已按实际容量协调。|
|69|[1b717e15](https://github.com/haoeeeee/kthena/commit/1b717e15447822523f112d620bfeb1695943f6c1) fix(modelserving): honor Role partitions when creating groups|适配移植|[39eafaf9](https://github.com/haoeeeee/kthena/commit/39eafaf924a0146049dfc5d530e14bda7612a3bc)|2|新建 ServingGroup 时分别按 Role 分区选版，PodGroup 使用对应 Worker 布局。|
|70|[eb2dae39](https://github.com/haoeeeee/kthena/commit/eb2dae39d44f0f1b5cdd7e9102868df3f70531ef) fix(modelserving): converge empty group member scaling|后续替代或撤销|—|—|空成员的持久化目标和临时身份被 71、72、79 改写。保留独立伸缩、待终止成员退出的最终验收，见 71、79、80。|

## 第 71–84 笔

|序号|原提交及标题|处理方式|移植后提交|冲突|处理依据与保留行为|
|---|---|---|---|---:|---|
|71|[b1e243ad](https://github.com/haoeeeee/kthena/commit/b1e243adf6b541b7273cf4037fa659e9ae86de88) fix(model-serving): scale role replicas independently across groups|适配移植|[6ff345ac](https://github.com/haoeeeee/kthena/commit/6ff345acd2648cd7cec8ab762c79dd598ea92f44)|5|保留已有实例历史版本。无历史证据的新实例按分区选版。各 ServingGroup 独立伸缩，不能因其他组尚未就绪而阻塞。|
|72|[3c431be2](https://github.com/haoeeeee/kthena/commit/3c431be21d1d4330d67c49e98715cc8d0db53d79) fix(modelserving): remove private member state ConfigMap|后续替代或撤销|—|—|当前不存在待删除的私有成员 ConfigMap。不可整笔照搬删除补丁。其余最终要求分别落实到 57、62、71、74、80 并核对状态更新。|
|73|[afab4488](https://github.com/haoeeeee/kthena/commit/afab448865e0dd3fee53451c29e5c740b97c79a3) fix(modelserving): remove immutable configuration revision baselines|后续替代或撤销|—|—|50 的私有配置基线未引入，撤销补丁无需重放。不可变更新校验保留。|
|74|[e299cfda](https://github.com/haoeeeee/kthena/commit/e299cfda7a9117f36822d2b4a46240cfc639815c) fix(modelserving): keep role creation completion in memory|适配移植|[4fcab6da](https://github.com/haoeeeee/kthena/commit/4fcab6dad7426c0a9872d47b4ef76d1e20622db0)|4|完整创建后按进程内成员证据区分故障与创建中缺员。|
|75|[16e9ea96](https://github.com/haoeeeee/kthena/commit/16e9ea96200a9c171d8f071b43efe32a0618a9a4) fix(controller): include expanded formal roles in coordinated rollout|已有对应实现|—|—|stableRolePopulationInRound 已纳入新增正式 Role，排除标记 surge，保留当前实际观测和协调器。|
|76|[a8e121cd](https://github.com/haoeeeee/kthena/commit/a8e121cd74edfa39f6c2f8ecfff9724225ab932c) fix(model-serving): fence ranktable lifecycle and resolve applied layouts|适配移植|[a8634d3b](https://github.com/haoeeeee/kthena/commit/a8634d3b9ba876b64f86f27993a5b44d29563221)|1|按实际版本维护 Ranktable，历史读取和驱逐校验 ModelServing UID。|
|77|[aa8181f9](https://github.com/haoeeeee/kthena/commit/aa8181f9a08bb0ab2229bb56bfabc088bda66c59) fix(model-serving): skip unannotated ranktable participants|适配移植|[cc3ce956](https://github.com/haoeeeee/kthena/commit/cc3ce9569a35ae0134804da7e834b126163de2cf)|0|未注解成员不参与通信表计算，补齐注解后刷新。测试使用插件链，隔离异步 Event，Hash 只读断言另复跑 50 次。|
|78|[0d28a680](https://github.com/haoeeeee/kthena/commit/0d28a680b51e0d90f2d1520057e7ffcdf938f084) fix(modelserving): finish orphaned role deletion plans|适配移植|[71705dce](https://github.com/haoeeeee/kthena/commit/71705dcea90dc32297ca628cf64efb19742e724e)|3|Role 或所属 ServingGroup 记录消失后，仅继续清理原 UID 集合，保留替代 Pod。|
|79|[be08d8de](https://github.com/haoeeeee/kthena/commit/be08d8de25b5db88af5f8e974f63c6d38ce15b33) fix(modelserving): project empty capacity without applied identities|适配移植|[9e2c68bb](https://github.com/haoeeeee/kthena/commit/9e2c68bb97119d1369b0ca225ab26cab94e416f7)|4|全部 Role 主动缩零后不保留空 ServingGroup 身份，availableReplicas 显示 0。重新扩容按 partition 选版。|
|80|[88bbb316](https://github.com/haoeeeee/kthena/commit/88bbb31632bc2c3aa01b5c914c2a9f99e3c4f68c) fix(modelserving): retire completed zero-scale groups promptly|适配移植|[bc7d3b19](https://github.com/haoeeeee/kthena/commit/bc7d3b194d5cb9192a7a44ef28c55daabe9784d3)|3|等待原成员及删除任务完成，清理 PodGroup、插件和 Store。处理回调晚于再扩容的情况。|
|81|[5ff93640](https://github.com/haoeeeee/kthena/commit/5ff93640a3b35a274b0577b8d0f0e7046f80abdc) fix(modelserving): settle partitioned Role rollout status|适配移植|[29d00e94](https://github.com/haoeeeee/kthena/commit/29d00e94309eb9c223f4e25cf1e4f84788ba55e2)|2|Role 滚动升级按实际可更新范围判断停止，保留历史版本和全量副本计数。|
|82|[04f6ca0d](https://github.com/haoeeeee/kthena/commit/04f6ca0d293bd52e0b98209c21f395c7dd717a7f) fix(modelserving): stage dependency-gated expansion gang requirements|已有对应实现|—|—|role_coordinated_expansion.go:82 已有 stageCoordinatedExpansionGang。保留社区依赖检查和按阶段计算调度要求。|
|83|[3e892007](https://github.com/haoeeeee/kthena/commit/3e8920078a529137f4a902cc5f3b868a6cd31f4a) fix(model-serving): mount ranktables before device annotations|原补丁移植|[0f98e916](https://github.com/haoeeeee/kthena/commit/0f98e91665c109829cce9ed470f5b577f9e957ea)|0|设备注解到达前挂载 Ranktable，补齐后更新通信成员。|
|84|[cf918f17](https://github.com/haoeeeee/kthena/commit/cf918f17f6b44d5dd1c08e68b35ad1c1ccb0ccda) fix(modelserving): restore scoped deletion lifecycle|适配移植|[ab8d52e0](https://github.com/haoeeeee/kthena/commit/ab8d52e0d95d521295ca469cee915165925d9d18)|5|删除前标记原始 Pod 集合，按 UID 恢复删除任务，保护同名替换和无关实例。|

## 第 85–92 笔

|序号|原提交及标题|处理方式|移植后提交|冲突|处理依据与保留行为|
|---|---|---|---|---:|---|
|85|[51c906a1](https://github.com/haoeeeee/kthena/commit/51c906a18dd5242d407d619ae26c9c0886cd99a4) fix(modelserving): decouple Pod notifications from lifecycle locking|适配移植|[2a2354fb](https://github.com/haoeeeee/kthena/commit/2a2354fb4227bea11a63ddc58ff4f7a948b6a33c)|8|恢复故障计时、创建回执、Pod 通知解耦和插件顺序，保留 Hash 队列。按 UID 保护同名新 Pod，旧成员仍在时也忽略过期删除事件。同名新 UID 已存在时，不让旧通知触发二次恢复。|
|86|[41207294](https://github.com/haoeeeee/kthena/commit/41207294269d542dc1d5b2194fa1f9aa4f1cff36) fix(modelserving): skip semantically unchanged PodGroup updates|已有对应实现|—|—|PodGroup 更新前已用 Semantic.DeepEqual 比较完整 Spec，社区对应 2433fcd0。第 04 笔接入拓扑配置后继续沿用。|
|87|[a36c082f](https://github.com/haoeeeee/kthena/commit/a36c082fe754649e6c8b997016cf5ec79c397ca8) fix(modelserving): handle failed pod when recovery policy is none|适配移植|[34af8589](https://github.com/haoeeeee/kthena/commit/34af85893a0173f8510b36ded7b4d505bfa44585)|7|None 策略仅补建终态 Failed Pod，保留宽限期及禁用语义。|
|88|[c488198a](https://github.com/haoeeeee/kthena/commit/c488198a9ac3af3db3f1a66b29e2309939e3f336) feat(controller): guard ModelServing rollouts on release-1.0|适配移植|[00ab50bb](https://github.com/haoeeeee/kthena/commit/00ab50bba8a825210fe231db830cec3feba07ba8)|1|Index 和 Hash 恢复 Rollout Guard，允许独立调整副本数。|
|89|[90f95ae0](https://github.com/haoeeeee/kthena/commit/90f95ae0af635cf70f3a284f06d96393033589f2) fix(modelserving): report rollout protection in status|适配移植|[312e158f](https://github.com/haoeeeee/kthena/commit/312e158f893717301f34f37bf372f3e9aa897203)|3|恢复 RolloutBlocked 条件及 Index 版本检查。|
|90|[b1a85ee6](https://github.com/haoeeeee/kthena/commit/b1a85ee66c5665c38bb0b0726c2922fa0465788c) fix(webhook): allow valid privileged pod templates|适配移植|[5ab02fc7](https://github.com/haoeeeee/kthena/commit/5ab02fc7e038705614a8626ae8efc403ae1fd38f)|0|允许合法特权模板，复用本分支准入测试辅助函数。原测试引用缺失的 admitContract，改用本分支的 admitPlugins 验证创建和更新。|
|91|[b3e0255b](https://github.com/haoeeeee/kthena/commit/b3e0255b32282ba7f732370aa6a8d331069dd39d) feat: support maxUnavailable for eviction protection|适配移植|[ecaccef6](https://github.com/haoeeeee/kthena/commit/ecaccef67e3294cf4b3444e196372f126d7c4cc9)|2|复用社区 maxUnavailable，仅在更新校验时兼容未变的 minAvailable 和 roleMinAvailable。新建及改成越界值仍拒绝，校验副本不改写存储值。|
|92|[73148c8c](https://github.com/haoeeeee/kthena/commit/73148c8c11f9cd5a3a097cc240f73c4904c71b03) fix(modelserving): allow scale-to-zero with retained partitions|适配移植|[57bc354c](https://github.com/haoeeeee/kthena/commit/57bc354cf6be81a076d61dd82e243d23d0e45162)|6|保留既有 partition，缩零清理普通和 surge 实例，忽略已回收零副本 Role 的迟到删除通知。正副本数时仍拒绝新设越界值，零副本沿用社区豁免。|
