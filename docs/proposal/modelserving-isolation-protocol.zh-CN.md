# ModelServing 一键故障隔离设计方案

## 1. 需求概述

推理服务发生故障时，自动恢复可能先删除故障 Pod，排障人员就失去了现场。直接关闭恢复又可能让服务一直缺少副本。

**一键故障隔离允许保留原 Pod，同时让 Kthena 创建替代副本。** 上层服务选定现场，解除这些 Pod 与 ModelServing 的管理关系（下称“脱管”）。原 Pod 仍在集群中，Kthena 只管理剩余成员和新建的副本。

以一次 Role 实例隔离为例。ServingGroup `model-x7k2p` 中，`decode-h4q9m` 的 Worker 发生故障。上层服务保留该实例的 Entry 和 Worker，Kthena 在同一个 ServingGroup 内创建 `decode-r8n3v`。Prefill 实例保持不变。

![Role 实例隔离前后。ServingGroup 身份不变，故障 Decode 实例脱管，新 Decode 实例接替它。](images/pod-isolation/role-isolation-pods.png)

## 2. 需求分析

### 2.1 目标（Goals）

- 支持一次选择一个或多个 Pod、一个 Role 实例或一个 ServingGroup，保留所选范围内的原 Pod。
- 批量脱管过程中，避免 Kthena 提前删除其余目标成员或补建刚脱管的成员。
- 隔离结束后，Kthena 自动补齐期望副本。已脱管 Pod 退出受管副本统计和内部服务发现。

### 2.2 非目标（Non-goals）

隔离只解除 Kthena 的管理关系，不冻结进程，也不提供网络隔离。外部路由、推理引擎通信和业务恢复由使用方处理。节点故障、容器重启和外部删除仍可能影响现场。

### 2.3 同类方案分析

[ReplicaSet 支持将单个 Pod 移出副本集合并自动补齐](https://kubernetes.io/docs/concepts/workloads/controllers/replicaset/#isolating-pods-from-a-replicaset)。具体改哪个标签取决于 ReplicaSet 的 [`spec.selector`](https://kubernetes.io/docs/concepts/overview/working-with-objects/labels/#label-selectors)。例如 `matchLabels` 要求 `app: inference`，删除故障 Pod 上的 `app` 标签或将值改为 `debug`，该 Pod 就不再匹配。期望副本数不变时，ReplicaSet 会创建一个新 Pod。

[LeaderWorkerSet（LWS）v1.1 的副本管理](https://lws.sigs.k8s.io/stable/docs/concepts/leaderworkerset/group-identity/)在创建负载时通过 `spec.groupIdentity` 选择模式，创建后不可切换。假设有 3 个副本，中间一个不健康，此时缩到 2 个。

- **Ordinal（默认）** 由 StatefulSet 管理 Leader，三个副本编号为 0、1、2。缩容删除 2，即使故障发生在 1。保留的副本可以继续使用原序号和可预测的 DNS 名称。
- **Hash** 由 Deployment 管理 Leader，每个副本有独立的随机标识。Worker 的就绪情况参与 Leader 就绪判断，ReplicaSet 缩容时可优先淘汰未就绪副本。替换整个副本会改变标识和 Leader 地址。副本内的 Worker 仍由 StatefulSet 管理，沿用 1、2 等序号。

LWS 展示了如何在替换副本时分配新身份。单独保留旧 Worker 并在原实例内补建同一编号时，固定的 Worker 名称仍会冲突。这是 ModelServing 另外提供 `pod-hash` 插件的原因。

ModelServing 需要处理三层关系。一个 ServingGroup 内可以有多个 Role 实例，一个 Role 实例又包含 Entry 和 Worker。隔离一个 Worker 时，只缺一个成员。隔离整个 Role 实例时，移出最后一个成员才会缺一个实例。隔离整个 ServingGroup 时，即使其中某个 Role 实例先被清空，也不能在原 ServingGroup 内重建它。因此上层服务必须在修改第一个 Pod 前声明完整隔离范围。

### 2.4 需求约束

**一个 ModelServing 同时只允许一笔请求，一笔 Pod 请求可以选择多个目标。** 同一笔内允许跨 Role 实例、跨角色类型、跨 ServingGroup。不同 ModelServing 分别发起请求，可以并行。Role 或 ServingGroup 请求仍只选一个实例。

同一注解只能保存一笔请求，覆盖会提前解除上一笔的保护。上层服务一次写入完整名单，执行期间不增删目标、不单独解除某个 Pod。整笔解除且旧请求重试结束后才可发起下一笔，无需等替代 Pod Ready。

**目标正在删除、扩缩容或滚动升级时，上层服务不发起隔离。** 从选定目标到解除暂停，避免对同一批副本发起上述操作、触发自动伸缩或修改恢复策略。其他独立实例可继续调谐。该约束由上层服务协调，写入注解不会锁住目标。检查与逐个修改 Pod 之间仍可能发生变化，风险见第 3.3 节。

## 3. 解决方案

### 3.1 用户故事

- **US-1**　作为运维人员，我希望一次保留分布在不同 Role 和 ServingGroup 中的故障 Pod，让其他成员继续受管。
- **US-2**　作为运维人员，我希望保留一个 Role 实例的 Entry 和全部 Worker，排查多机协同故障。
- **US-3**　作为运维人员，我希望保留整个 ServingGroup，联合排查 Prefill、Decode 等角色之间的故障。

### 3.2 功能规格

`Index`（默认）不支持隔离。`Hash` 支持 Role 实例和 ServingGroup 隔离。在 `Hash` 下启用 `pod-hash` 插件后，额外支持单个和批量 Pod 隔离。**同一批 Pod 共用一个超时时间，全部脱管后统一解除，超时按实际结果恢复。**

**恢复粒度 ≤ 隔离粒度。** 隔离期间只暂停所选目标。若故障恢复会重建更大的范围，目标之外的健康成员也可能被意外删除。上层服务在发起前同时检查命名模式和 `spec.recoveryPolicy`。

| 隔离目标 | 允许的恢复策略 | 限制原因 |
| --- | --- | --- |
| Pod（单个或批量） | `None` | 仅补缺失成员，避免故障恢复连带重建同一 Role 实例的其他 Pod |
| Role 实例 | `None`、`RoleRecreate` | 恢复范围最多覆盖这个实例，不影响同一 ServingGroup 的其他实例 |
| ServingGroup | `None`、`RoleRecreate`、`ServingGroupRecreate` | 三种策略的恢复范围都在目标 ServingGroup 内 |

`None` 关闭主动故障恢复，仍会补齐缺员。默认策略为 `RoleRecreate`。例如即使启用了 `pod-hash` 插件，在默认策略下也不能只隔离 Worker，因为故障恢复还会重建同一实例的 Entry。

#### 为什么限制恢复范围

以 `ServingGroupRecreate` 为例。上层服务只想保留 Decode 的 Entry 和 Worker。Worker 刚脱管，Entry 还在，此时同一 ServingGroup 的 Prefill 也发生了独立故障，已满足恢复条件。

**即使 Kthena 能准确识别并忽略主动脱管事件，Prefill 的真实故障仍要求重建整个 ServingGroup。** Hash 控制器先选择是否让整个 ServingGroup 退出，再判断各 Role 的修复动作。按整组退出时，删除范围天然包含仍受管的 Decode Entry。

| 控制器的选择 | 对业务的影响 |
| --- | --- |
| 立即执行整组恢复 | Decode Entry 可能在脱管前被删除，现场不完整 |
| 暂缓整组恢复 | Prefill 的真实故障也必须等待隔离解除或超时，故障影响时间延长 |
| 只重建 Prefill，跳过 Decode | 改变了用户配置的整组恢复语义，原本要求一起替换的成员会跨批次运行 |

若支持跨粒度隔离，还要规定冲突时谁优先、被推迟的恢复何时重新判断，以及部分脱管后超时或控制器换主时如何处理。只在 Role 补建前增加一次判断，无法解决父级删除与保留现场的冲突。Pod 隔离搭配 `RoleRecreate` 也有同样问题。

**本期承诺隔离只暂停目标范围内的恢复。** 配置整组恢复时，请选择 ServingGroup 隔离。需要独立保留 Decode 且允许 Prefill 正常恢复的业务，应先确认各 Role 可以独立恢复，再选择 `RoleRecreate` 或 `None`。

### 3.3 风险与设计约束

**并发操作可能改变现场或补建结果。** 注解写入成功只表示 API Server 已保存请求。Kthena 无法通过一次准入检查保证后续多个 Pod 操作期间目标始终不变。

| 并发场景 | 可能出现的结果 |
| --- | --- |
| 目标正在删除 | 已进入 Terminating 的 Pod 即使移除控制引用也会继续退出，最终只能保留部分现场 |
| 同一副本池缩容或扩容 | 3 个 Decode 隔离 1 个，同时期望数从 3 降为 2，剩余 2 个已达标，不再补建。若改为 4，则共缺 2 个，新增实例无法与隔离请求一一对应 |
| 目标正在滚动升级 | 旧实例可能已被选中退出，尚未脱管的成员可能先被删除。新版本已占用副本名额时，也不能保证按原版本补建 |

**自动恢复可能先于隔离开始。** 假设采用 `RoleRecreate`，Worker 故障后，Kthena 已向 API Server 发出删除同一实例 Entry 的请求。此时上层服务才写入 Role 隔离注解。即使写入返回 HTTP 200，先前的删除仍可能成功，原 Entry 的现场就无法保留。

上层服务发现原 Pod 已进入删除状态或 UID 改变时，应停止后续操作并报告实际保留结果。可提前将 `spec.template.restartGracePeriodSeconds` 设为正值，为处理不健康 Pod 留出时间。该宽限期不延迟 Pod 已被删除后触发的恢复。

**批量脱管可能部分成功。** 第一个 Pod 已脱管而最后一个 Patch 持续失败时，前者也要等到整笔解除或超时才能补建。到期停止新 Patch，核实在途结果。已脱管的现场继续保留，未脱管的 Pod 继续受管，不回滚已成功的修改。

**现场仍占用资源。** 例如原来四个 Pod 各占一张 GPU，保留其中一个并补齐四个受管 Pod，就需要第五张 GPU。资源或配额不足时，新 Pod 可能处于 Pending。

### 3.4 可选方案 · 简化 Pod 名称

也可将 Pod 名称简化为 `<modelserving-name>-<hash>`，例如 `model-75xhs`。ServingGroup、Role 实例和 Pod 的成员编号全部通过标签表示。名称更短，层级变化也不会改变名称格式。

代价是从 `kubectl get pods` 的名称列或日志中的 hostname 无法直接判断所属 ServingGroup、Role 实例和 rank。为便于排障，采用保留层级信息的命名方式，超长名称才回退到短名。

## 4. 详细设计

### 4.1 Hash 模式下的副本管理与调谐

**Hash 改变了副本身份和控制器的决策方式。** Index 按固定序号补缺。Hash 根据当前还缺多少个实例来补建，替换整个实例时分配新 ID。Pod 事件唤醒所属 ModelServing，由控制器统一判断本轮应当扩缩容、恢复故障还是滚动升级。

#### 副本身份与 Pod 命名

创建时通过 `spec.replicaIdentity` 选择模式，省略时为 `Index`，创建后不可切换。以 Decode 实例中编号为 1 的 Worker 为例。

| 模式 | Pod 名称示例 | 替换时的变化 |
| --- | --- | --- |
| `Index` | `model-0-decode-0-1` | 沿用 ServingGroup 和 Role 实例序号 |
| `Hash` | `model-x7k2p-decode-h4q9m-1` | 替换 Role 实例时更换 `h4q9m`，同一实例内的成员名称固定 |
| `Hash` + `pod-hash` 插件 | `model-x7k2p-decode-h4q9m-1-75xhs` | 额外增加 Pod 后缀，允许同一编号的新旧 Pod 同时存在 |

表中 ID 为缩写。实际 Hash 名称通常包含 `g` 和 `r` 前缀，超长时会缩短。上层服务不能依赖名称段数、长度或顺序。

#### 上层启动脚本如何从解析 Pod 名迁移

先检查启动脚本、注册逻辑是否按 `-` 拆分 Pod 名或 hostname。以 `model-0-decode-2-1` 为例，旧脚本可能将三个数字分别当作 ServingGroup 序号 0、Decode 实例序号 2 和实例内成员编号 1。**Hash 取消前两个序号，保留成员编号。启用 `pod-hash` 后，成员编号也不再位于名称末尾。**

| 旧脚本要取的值 | 改名后继续解析的结果 | 建议读取来源 |
| --- | --- | --- |
| ServingGroup 序号 0 | Hash 下变成实例标识，无法转为原序号 | 用标签 `modelserving.volcano.sh/group-instance-id` 区分实例，展示名称读 `group-name` |
| Role 实例序号 2 | Hash 下不再有“第 2 个 Decode”这一固定位置 | 用标签 `modelserving.volcano.sh/role-instance-id` 区分实例，角色类型读 `role`，实例名称读 `role-id` |
| Pod 在 Role 内的编号 1 | 普通 Hash 的末段仍为 1，启用插件后取到随机串 `75xhs` | 容器直接读 Kthena 注入的 `WORKER_INDEX`，监听 Pod 的服务读标签 `modelserving.volcano.sh/rank`。Entry 为 0，Worker 从 1 开始 |

表中标签前缀均为 `modelserving.volcano.sh/`。容器可通过 Downward API 的 `fieldRef` 读取标签，例如在容器 `env` 中配置：

```yaml
env:
  - name: SERVING_GROUP_ID
    valueFrom:
      fieldRef:
        fieldPath: metadata.labels['modelserving.volcano.sh/group-instance-id']
  - name: ROLE_INSTANCE_ID
    valueFrom:
      fieldRef:
        fieldPath: metadata.labels['modelserving.volcano.sh/role-instance-id']
```

若一个 Pod 对应一个推理节点，且节点编号与实例内成员编号一致，启动参数可从 `--node-rank "${HOSTNAME##*-}"` 改为 `--node-rank "$WORKER_INDEX"`。若原脚本用 Group 或 Role 序号计算全局 rank、端口或固定分片，**没有等价的数字标签可直接替换**。需保留 Index，或先由业务维护稳定的数字映射。不能用 Hash 截断取模或临时排序保证序号稳定。

替换整个实例时重新发现 Service 地址。同一 Role 内启用插件后补员，Service 名称和 UID 保持不变，Pod 名、自动生成的 hostname 和地址可能改变。直接监听 Pod 时还要核对控制引用和 ModelServing UID，按 Pod UID 区分同一 rank 的新成员和旧现场。

下文介绍两种 Hash 配置共用的副本管理逻辑。Pod 的随机后缀及创建重试见第 4.2 节。

#### 示例一 · 一个 Worker 消失，控制器如何决定补什么

假设一个 ModelServing 下有 100 个 ServingGroup，每个有 10 个 Decode 实例，共 1,000 个。每个实例包含一个 Entry 和一个 Worker，恢复策略为 `None`。现在 `model-x7k2p` 中的 `decode-h4q9m` 丢失了 Worker。

**队列决定谁需要处理，分层计算确定哪里有缺口，状态机选择本轮动作。** 以上述事件为例，一轮调谐（Reconcile）分三步。

1. **入队。** Controller 记录受影响的实例，将所属 ModelServing 放入工作队列。同一个 ModelServing 的多条事件可以合并，ServingGroup 和 Role 不会各自启动一次调谐。
2. **观察（Observe）。** Entry 还在，因此 `decode-h4q9m` 仍算一个实例。所在 ServingGroup 的 10 个 Decode 实例中有 9 个完整可用。控制器更新这部分统计，复用其他 99 个 ServingGroup 的有效结果，得出全局仍有 1,000 个实例，只缺一个 Worker。
3. **决策与执行。** 假设没有其他待办工作，控制器选择 `Repair`，在原实例内补建 Worker。若下一轮观察到新 Pod 已创建但未就绪，选择 `Wait` 等待。全部就绪且没有版本变更时进入 `Full`。

![Hash 根状态机。每轮先观察，再选择一个可执行分支。收到新事件后，下一轮重新观察。](images/pod-isolation/hash-observe-base.png)

图中各分支是每轮的备选动作。假如同一个 ServingGroup 的情况发生变化，控制器会作出不同选择。

| 本轮观察 | 状态机的选择 |
| --- | --- |
| Entry 也消失，整个 Decode 实例已清空 | `Scale`。实际只剩 9 个实例，若没有在途创建，就为第 10 个实例分配新 ID |
| 用户把期望数从 10 调到 9，当前有 10 个实例 | `Scale`。选择一个实例退出。若下一轮发现删除标记已写入但删除尚未完成，按原 UID 续办（`Resume`） |
| Worker 丢失的同时，用户把期望数从 10 调到 11 | 先用 `Scale` 新增一个实例。下一轮核实创建已提交，原 Worker 仍缺失时再用 `Repair` 补员 |

每轮至多执行一类动作。创建已提交的实例会占用名额，即使尚未 Ready，也不会重复扩容。控制器换主后先从现有资源重建成员关系，再恢复增量计算。

#### 示例二 · 实例数量没变，为什么还要创建新实例

以 3 个 Decode 实例从稳定版 A 升级到 B 为例。`RoleRollingUpdate` 在各 ServingGroup 内按同名 Role 实例计数。若采用 `ServingGroupRollingUpdate`，下文的一份就代表整个 ServingGroup。滚动粒度在创建后固定。

**先确定最终配比。** `partition=1` 表示保留 1 份 A，另外 2 份运行 B。控制器先准备版本记录（`Bind`），再按配比换版（`Roll`）。当 1A + 2B 均已就绪且无未决操作时，进入 `Partition`，停在灰度目标。此时调节分区可以回滚或继续发布。

- 将 `partition` 调到 2，主动将一份 B 换回 A。
- 将 `partition` 调到 0，完成全量升级。全部就绪后进入 `Full`，B 成为新的稳定版。此后单独增大分区不会恢复 A。

**再确定替换顺序。** 下图展示从 3A 直接全量升级到 3B 的情况。`maxSurge=1` 允许额外创建一个实例，`maxUnavailable=0` 要求主动删除旧实例后仍有 3 个实例可用。

![从 3A 升级至 3B。先创建新版实例 u，等它就绪后再退出旧实例 c。](images/pod-isolation/hash-surge-rollout.png)

新版实例 `u` 启动期间，4 份容量已全部占用，控制器只能等待。`u` 就绪后才可删除旧实例 `c`，待 `c` 实际退出再创建下一份。**这次新增属于 Roll，因为期望数量始终为 3。** Hash 会保留已经预热的 `u`，无需在发布结束时为恢复序号再次重建。

**连续发布时只给两个版本分配最终份数。** 例如已有 1A + 2B，B 尚未全量发布，此时改发 C 并将分区调到 2。Index 会保护序号 0、1，若它们分别运行 A、B，最终可能留下 A、B、C。Hash 没有固定位置，一个分区值也无法指定各历史版本分别保留几份，因此统一保留 2 份稳定版 A，另外 1 份给目标版 C。过渡期间 B 仍可运行，历史版本记录也不受这一规则限制。

更多状态转换和逐轮执行细节见[技术设计附录](./modelserving-isolation-code-walkthrough.zh-CN.md#附录-hash-状态机与逐轮调谐示例)。

### 4.2 Pod Hash 随机命名与创建重试

**同一个 Worker 可以换一个 Pod 名称，仍然是原 Role 实例的第 1 号成员。** 普通 Hash 将成员编号放在名称末尾，旧 Pod 仍在时，同名请求无法创建新 Pod。Pod Hash 给 Entry 和 Worker 都追加随机后缀，允许保留旧对象，同时为同一成员创建新对象。

#### 成员身份与 Pod 名称

沿用示例一。假设恢复策略为 `None`，Entry 一直受管，Worker 1 被手动删除。下图的短 ID 和后缀仅作示意。

```text
ServingGroup model-x7k2p  /  Role 实例 decode-h4q9m

Entry  0   model-x7k2p-decode-h4q9m-0-b3q7n  （保留原 Pod 和 UID）
Worker 1   model-x7k2p-decode-h4q9m-1-75xhs  （旧 Pod 已删除）
                ↓ 同一 Role 实例补建 rank 1
Worker 1   model-x7k2p-decode-h4q9m-1-k8f2d  （新 Pod，新 UID）
```

在同一个 ModelServing UID 下，Kthena 用完整的 ServingGroup 实例 ID、Role 名、Role 实例 ID 和 rank 定位受管成员，用 Pod UID 区分每次实际创建的对象。容器重启和原地升级保留 Pod 名称与 UID。故障删除或手动删除后重新创建时，名称可以变化，也允许复用已释放的名称。保留现场时，旧 Pod 已脱管且仍占用原名，替代 Pod 必须使用另一个名称。

#### 配置与实现选择

本稿采用 Hash 模式下的内置插件方案。创建 ModelServing 时一次配置，覆盖所有 Role 的 Entry 和 Worker，运行期间不能增删插件或改变其作用范围。

```yaml
spec:
  replicaIdentity: Hash
  plugins:
    - name: pod-hash
      type: BuiltIn
```

另一种做法是新增 `replicaIdentity: PodHash`，由 Controller 在构造 Pod 时直接生成最终名称。这样其他插件天然能读到最终名称，但需要扩展 CRD 枚举、准入校验、调谐入口和各处 Hash 模式判断。采用插件可以保留现有的 `Index`、`Hash` 两种取值，代价是需要保证命名插件先执行，并由 Controller 传入重试名称。

#### 一次创建只随机命名一次

第 4.1 节的状态机先决定是否需要补建。Controller 只对缺失的 rank 构造 Pod，已存在的受管 Pod 即使处于 Pending 也占据该位置。命名插件在 `OnPodCreate` 中确定名称，Controller 随后用最终名称登记内存中的在途请求（`inFlight`），再向 API Server 提交创建。

以补建 Worker 1 时请求超时为例，后缀 `k8f2d` 在同一次创建中保持不变。

| 调谐轮次 | Controller 观察到什么 | 本轮动作 |
| --- | --- | --- |
| 第 1 轮 | Worker 1 缺失 | 随机生成 `…-1-k8f2d` 并提交创建。请求超时，保留原名称，记录结果未知 |
| 第 2 轮，已查到 | 发现名称、归属、成员身份和版本匹配的 Pod | 确认创建完成，清除记录，等待 Pod 就绪 |
| 第 2 轮，仍未查到 | 到达复查时间，直接查询 API Server 后仍缺员 | 重新判断是否仍允许补建。允许时只给该 rank 传回原名 `…-1-k8f2d`，插件复用原名重试 |
| 后续轮次 | 重试返回 `AlreadyExists` | 继续核实第一次请求的结果。不能换名再建，也不能仅凭名称相同确认成功 |

首次创建明确被拒绝时可结束本次请求。若首次就返回同名冲突，先刷新实际成员，仅在确认原名被已脱管的旧 Pod 占用、该 rank 仍缺员时重新取名。归属不明时报告冲突。正常路径无需为生成后缀逐个查询候选名，也无需保存候选序号。

#### 对现有行为的影响

- **副本管理。** 扩缩容和滚动升级仍按 ServingGroup、Role 实例和版本计算。单个 Worker 换名不增加 Role 副本，不改变 `partition`、`maxSurge` 或恢复粒度。替换整个实例时沿用第 4.1 节的新实例 ID 分配规则。
- **身份校验。** Controller 重建快照和驱逐准入共用名称校验。仅开启插件时接受带合法后缀的名称，仍校验控制引用、完整身份标签和 rank。普通 Hash 保留原校验。超长名称先缩短基础名，为后缀预留空间，最终名称满足 63 字符的 hostname 限制。
- **网络与启动参数。** 命名插件先于 Headless Service 插件执行。自动设置的 hostname 跟随最终 Pod 名称，Entry 和全成员 Service 仍按 Role 实例命名。单 Pod 补建不更换 Service 名称或 UID。启动脚本、监控和依赖名称解析的插件应从 rank 标签或 `WORKER_INDEX` 取编号，名称末段已变为随机串。

#### 换主后，按 rank 清理重复 Pod

**每个应当存在的 rank 最终保留一个受管 Pod。** 这沿用 [ReplicaSet 按实际副本数补缺或清理超量的思路](https://github.com/kubernetes/kubernetes/blob/v1.34.0/pkg/controller/replicaset/replica_set.go#L550-L638)。Kthena 在同一个 Role 实例内逐个核对 rank。两个 Worker 即使总数正确，也可能同时缺少 rank 2、重复创建 rank 1。

例如旧 Controller 已提交创建 Worker 1 的请求，换主时 API Server 还查不到它。新 Controller 也为 Worker 1 创建了一个随机名称的 Pod。两个请求先后成功，下一轮按实际对象收敛。

```text
decode-h4q9m       换主后观察到的 Pod                  清理结果
Entry  0          …-0-b3q7n                          保留
Worker 1          …-1-k8f2d   先创建                 保留
                  …-1-m6n9c   后创建                 删除，等待该 UID 消失
Worker 2          …-2-f4w8s                          保留

已脱管 Worker 1    …-1-75xhs                         保留现场，不参与上述比较
```

1. **按成员核对。** 只比较同一 ModelServing、ServingGroup 和 Role 实例内同一 rank 的受管 Pod。缺员时按原策略补建，只有一个时沿用该成员。已脱管的 Pod 永远不进入清理名单。
2. **选定保留对象。** 身份、版本和模板一致时，在未进入删除流程的成员中保留创建时间最早的 Pod，同一时间按 UID 字典序选最小者。Ready 的变化不改变选择。版本冲突或身份无法确认时，停止相关范围的自动清理并报告事件。
3. **只删除多余成员。** 删除前重新确认保留对象仍在，按目标 UID 和资源版本提交删除。等待多余 UID 实际消失后重新计数。只要原 rank 仍有受管成员，就不因这次清理触发 Role 或 ServingGroup 恢复。若成员全部消失，按真实缺口重新判断恢复范围。

**允许短暂超量。** 清理完成前，相关 Role 不提供可用容量，滚动升级不能据此淘汰旧实例。重复 Pod 可能已占用 GPU 或被 Headless Service 选中，重复 Entry 可能短暂返回多个地址。此方案保证在对象稳定、身份可核实且删除成功后收敛，不保证任意时刻只有一个 Pod 运行。

### 4.3 上层服务如何发起、执行和解除隔离

#### 第一步　在 ModelServing 上声明目标

使用一个 `workload.kthena.io/fault-isolation` 注解。`scope` 指定粒度。单目标用 `name`，批量 Pod 用 `names`，二者互斥。`timeoutSeconds` 对整笔请求生效，省略时取 120 秒。

**Pod**　`name` 直接取 Pod 的 `metadata.name`。上层服务另行记录原 UID，逐个修改时校验。

```yaml
metadata:
  annotations:
    workload.kthena.io/fault-isolation: '{"scope":"Pod","name":"model-x7k2p-decode-h4q9m-1-75xhs"}'
```

**批量 Pod**　以下三个 Worker 分属两个 ServingGroup，覆盖 Prefill 和 Decode。上层服务先核对完整名单，每个 Pod 必须由同一 ModelServing UID 控制。`names` 非空、名称不重复。任一目标不符合要求时不发起整笔请求。

```yaml
metadata:
  annotations:
    workload.kthena.io/fault-isolation: >-
      {"scope":"Pod","names":[
        "model-x7k2p-decode-h4q9m-1-75xhs",
        "model-x7k2p-prefill-p3m8t-1-a4s9d",
        "model-v6n2c-decode-r8n3v-1-b7k5w"
      ],"timeoutSeconds":30}
```

**Role 实例**　`name` 取 `<group-name>/<role-id>`，两段分别来自目标 Pod 的 `modelserving.volcano.sh/group-name` 和 `modelserving.volcano.sh/role-id` 标签。仅填写 `decode` 会选不出具体实例。

```yaml
metadata:
  annotations:
    workload.kthena.io/fault-isolation: '{"scope":"Role","name":"model-x7k2p/decode-h4q9m","timeoutSeconds":180}'
```

**ServingGroup**　`name` 取 `modelserving.volcano.sh/group-name` 的完整值。

```yaml
metadata:
  annotations:
    workload.kthena.io/fault-isolation: '{"scope":"ServingGroup","name":"model-x7k2p"}'
```

示例中的 30 秒覆盖全部三个 Pod，每次 Patch 和重试都不重新计时。上层服务从发送请求起计时，Kthena 从首次读到该请求起计时。正常完成立即解除，无需等到超时。

**超时只覆盖上层服务执行脱管的时间。** 例如第 0 秒写入请求，第 3 秒全部脱管并清除注解，Kthena 下一轮即可补建。若上层服务第 1 秒中断且无人清理，默认需等到控制器首次观察后约 120 秒才恢复调谐，之后才开始调度和拉起。换主可能进一步延长等待。

[Red Hat 的 vLLM 测试](https://next.redhat.com/2026/01/29/skip-the-jitters-fast-trusted-model-kernels-with-oci-caching/)中，Llama 3.1 8B Instruct 的启动耗时约 112 秒，预加载编译缓存后约 62 秒。该数据来自模型启动日志，集群调度、镜像拉取和业务就绪还需单独测量。不能用模型加载时长确定隔离超时。

**取值建议。** 120 秒沿用为默认兜底值。上层服务按目标 Pod 数量统计从发起到清除注解的 P99 耗时，再预留一次重试时间。单 Pod 可先将超时设为 15 秒进行压测，较小的 Role 实例可试用 30 秒，较大的 ServingGroup 按实测配置。过短可能在最后一个 Pod 脱管前触发恢复，过长会在上层服务中断时延后补建。

#### 第二步　逐个修改目标 Pod

上层服务先记录目标 Pod 清单，确认没有其他隔离请求后，带上刚读取的 ModelServing UID 和资源版本作为写入前提。发生冲突时重新读取，不能覆盖已有请求。写入成功且返回内容与请求一致，即可开始脱管，无需 Kthena 回写确认。每次修改前确认注解值未变且未超时，并核对原 Pod UID 和归属，在同一次 Patch 中删除适用字段。

| 删除项 | 何时删除、为什么 |
| --- | --- |
| `metadata.ownerReferences` 中指向当前 ModelServing 的控制引用 | 必删。解除 Kthena 对该 Pod 的管理 |
| 注解 `scheduling.k8s.io/group-name` | 关联原 Volcano PodGroup 时删除，使旧 Pod 退出原 PodGroup |
| 标签 `modelserving.volcano.sh/name` | 启用 Headless Service 插件时删除，使旧 Pod 退出 Entry 和全成员服务的选择范围 |
| 标签 `modelserving.volcano.sh/scale-owner` | 仅当该 Pod 是该 ServingGroup 的 HPA 采样代表时删除。Hash 路径用此标签选择代表，移除后旧 Pod 退出采样，Kthena 按需重选 |

#### 第三步　解除暂停

上层服务完成脱管后，校验 ModelServing UID、最新资源版本和完整注解原值，再删除注解。Kthena 随即重新协调。上层服务中断时，到期由 Kthena 恢复协调并尝试清除注解。已经脱管的 Pod 继续保留，未脱管的成员重新适用正常恢复策略。

Kthena 在首次读取时安排到期唤醒，即使没有新的 Pod 事件也会重新协调。计时只保存在内存中。换主后注解仍在就重新计时，实际等待可能延长。清键失败时当前主控制器继续恢复并重试清理。上层服务到时停止发送新 Patch，核对已发出的操作。

### 4.4 Pod、Role 实例和 ServingGroup 三种粒度的隔离实现

#### 隔离如何改变第 4.1 节的状态转移

**隔离不增加新的状态，也不暂停整个 ModelServing。** Kthena 在 `Observe` 中读取隔离目标，先排除本轮不允许执行的动作，再按原优先级选择分支。下图与第 4.1 节逐行对应。橙色标出影响动作选择的主要变化，其余分支仍按原规则处理。

![在同一张 Hash 根状态机图上标注隔离判断。Observe 识别脱管，Scale 暂缓目标缺口，Repair 排除目标成员，Roll 防止绕过，Wait 等待解除或超时。](images/pod-isolation/hash-observe-isolation.png)

注解变化或 Pod 失去控制引用时，Controller 重新核对原 UID 和当前归属。即使事件过滤器触发了删除回调，已脱管的 Pod 也不会触发故障恢复。提交写入前再次检查隔离目标。其他实例的正常恢复、缩容和发布不受阻塞。

#### 上层服务已清除注解，如何识别主动脱管？

**注解决定是否继续暂停，原 Pod 的状态决定是否发生了脱管。** 上层服务可以连续完成注解写入、逐个脱管和清除注解，无需等待 Kthena 确认。即使控制器只观察到最终结果，也会核查从受管集合中消失的原 Pod。

例如 Prefill 仍在，Decode 实例的 Entry 和 Worker 同时退出受管集合，策略为 `None`，期望副本数不变。假设控制器上一轮见过两个成员。

| 核查结果 | 解除后的补建行为 |
| --- | --- |
| 两个原 Pod 都已删除 | 沿用普通丢失处理，控制器可保留原 Role ID，通过 `Repair` 补回两个 Pod |
| 两个原 UID 都还在，已解除控制关系，身份标签吻合 | 确认整个实例脱管，释放旧 Role ID，通过 `Scale` 分配新 ID |
| 本地缓存只看到 Worker 脱管 | 直接向 API Server 刷新受管成员，再决定补 Worker 还是替换整个实例，避免提前在旧实例内补员 |

**现场保留要求。** 上层服务清除注解后可立即结束隔离操作，清理原 Pod 要等到替代副本已创建。若原 Pod 在控制器核实前就被删除，且注解也已清除，系统无法还原脱管历史，只能按普通缺失处理。查询失败时重试。

#### 示例 · 同一个 Worker 故障下的三种隔离选择

沿用第 4.1 节示例一，启用 `pod-hash` 插件，每个 ServingGroup 另有一个 Prefill 实例。假设当前没有版本变更。

这次 `model-x7k2p` 中的 `decode-h4q9m` 出现故障。**与第 4.1 节中 Worker 已经丢失的情况不同，这次故障 Worker 仍在，能够保留现场。** 上层服务选择隔离范围，记录目标 Pod 的名称和 UID，向 ModelServing 写入对应注解。写入成功后即可逐个脱管。

以下三种选择从同一个故障现场分别开始。先看只处理 Worker 的结果，再看扩大隔离范围后，哪一步会改变控制器的决策。

##### US-1 · 保留一个或多个指定 Pod

上层服务指定 `scope=Pod`，按原 Pod 名选择 Worker 1。按第 4.3 节移除它的控制引用和适用的关联字段后，原 Pod 仍占用名称 `model-x7k2p-decode-h4q9m-1-75xhs`。

控制器从原 Pod 标签定位对应的 ServingGroup、Role 实例和 rank。Entry 仍受管，局部汇总结果与第 4.1 节相同，10 个 Decode 实例都在，仅缺 rank 1。区别在于这次有有效隔离请求，控制器暂缓该 rank 的 `Repair`。上层服务删除隔离注解后，下一轮 `Observe → Repair` 创建 `model-x7k2p-decode-h4q9m-1-k8f2d`。新旧 Worker 名称不同，原 Entry 的 UID 和 Role ID 都不变。

**跨实例批量示例。** 沿用第 4.3 节的三个 Worker，假设各自的 Entry 都还在。Kthena 按完整实例身份和 rank 区分三位成员，即使它们都是 Worker 1，也不会相互覆盖。

```text
ModelServing model                         同一笔请求，共用 30 秒
├─ ServingGroup model-x7k2p
│  ├─ decode-h4q9m    [Entry 受管]  [Worker 1 已脱管]
│  └─ prefill-p3m8t   [Entry 受管]  [Worker 1 已脱管]
└─ ServingGroup model-v6n2c
   └─ decode-r8n3v    [Entry 受管]  [Worker 1 等待重试]
```

- **全部成功。** 第三个 Worker 脱管后，上层服务清除注解。Kthena 在三个原 Role 实例内分别补建 Worker 1。统一解除允许控制器分轮执行，三个新 Pod 不保证同时就绪。
- **第三个始终未脱管。** 到期只补前两个缺员，第三个仍受管。名单外的 Worker 若同时丢失，即使属于同一 Role，也可正常补建。
- **同一批还选中某个实例的最后一个成员。** 该 Role 清空时改为补一个新 Role。若整个 ServingGroup 也清空，则只补一个新 ServingGroup。其他实例仍按各自缺口处理。

##### US-2 · 保留整个 Decode 实例

需要联合排查 Entry 和 Worker 时，上层服务从一开始就指定 `scope=Role`、`name=model-x7k2p/decode-h4q9m`。下表按时间列出关键观察点，假设没有其他待执行的操作。实际调谐可以合并事件，上层服务无需逐步等待 Controller 确认。

| 上层服务或集群发生的变化 | Kthena 在 Observe 中看到什么 | 本轮决策 |
| --- | --- | --- |
| ① 隔离注解写入成功 | 目标为整个 Role 实例，两个 Pod 仍受管 | 记录暂停范围和到期时间，限制该实例的恢复与补建 |
| ② 上层服务先脱管 Worker | Entry 仍在，当前 ServingGroup 仍有 10 个 Decode 实例，其中 1 个缺员 | 过滤该实例的 `Repair`，不补 Worker，也不因这次脱管删除 Entry |
| ③ 上层服务再脱管 Entry | 原实例已无受管 Pod。当前 ServingGroup 的 Decode 从 10 个降到 9 个，整个 ModelServing 从 1,000 个降到 999 个 | 缺口已转到 `Scale`。实际缺 1 份，暂缓 1 份，本轮可新增 0 份，进入 `Wait` |
| ④ 上层服务核实两个原 UID 已脱管，删除注解 | Prefill 和另外 9 个 Decode 实例仍在，仍缺 1 个 Decode 实例 | `Observe → Scale`，为新实例分配 `decode-r8n3v`，创建 Entry 和 Worker |
| ⑤ 新实例已创建，尚未就绪 | 实例数已回到 10，只有 9 个完整可用 | 若只剩等待就绪，进入 `Wait`，不再创建第 11 个实例 |
| ⑥ 新实例的两个 Pod 均已 Ready，关联资源同步完成 | 100 个 ServingGroup 均满足期望，1,000 个 Decode 实例均可用 | `Observe → Full`，原来的两个 Pod 仍可按旧 Role ID 查询 |

**为什么第③步不能只暂停 Repair？** 此时原实例已经消失，无法再按原 Role ID 拦截新实例的创建。控制器必须在 `model-x7k2p` 的 Decode 副本计算中暂缓一份。若同时另有一个 Decode 实例意外消失，实际只剩 8 个，扣除隔离的一份后仍可先补一个。其他 99 个 ServingGroup 的恢复也照常处理。

##### US-3 · 保留整个 ServingGroup

如果还要排查 Prefill 和 Decode 的协同问题，上层服务指定 `scope=ServingGroup`、`name=model-x7k2p`，逐个脱管全部目标 Pod。假设先处理完 10 个 Decode 实例，再处理 Prefill。

- **只剩 Prefill 时**，原 ServingGroup 仍存在。控制器先检查父级隔离范围，跳过其下全部 Role 实例的恢复和补建。即使 Decode 数量已降到 0，也不会像 US-2 那样只暂缓一份、补回另外 9 份。
- **最后一个 Prefill Pod 脱管后**，受管 ServingGroup 从 100 个降到 99 个。控制器在 ModelServing 层暂缓一个 ServingGroup 缺口，不再为原 ServingGroup 计算子实例缺口。
- **上层服务删除隔离注解后**，若仍缺一份，`Scale` 创建一个新 ServingGroup，分配新的 Role 实例 ID，按模板和启动依赖创建 Prefill 与 10 个 Decode 实例。原 ServingGroup 的 Pod 按旧 `group-name` 查询。

#### 隔离超时按恢复策略处理

**到期即解除暂停，按 `spec.recoveryPolicy` 处理部分脱管造成的缺员。** 已脱管的 Pod 保留现场，Kthena 不代替上层服务继续脱管。未脱管的成员可能随正常恢复被删除。

例如 US-2 第②步后超时，Worker 已脱管，Entry 仍受管。默认的 `RoleRecreate` 会重建该 Decode 实例，保留已脱管的 Worker。若配置为 `None`，则保留 Entry，只尝试补齐 Worker。US-3 允许使用 `ServingGroupRecreate`，此时部分脱管造成的缺员按 ServingGroup 粒度恢复。

**普通 Hash 的限制。** 当 `None` 要求在原 Role 内补建，而脱管 Pod 仍占用固定名称时，补建会被阻塞。Kthena 报告名称冲突，不删除现场，也不擅自扩大恢复范围。启用 `pod-hash` 后可用新的随机名称补建。

若尚无成员脱管且没有其他故障，超时本身不触发删除。若目标已全部脱管，按当前副本缺口补建，避免重复替换。

#### 批量缺口计算与控制器重启

**暂停只在实际缺口所在层生效。** 按实际清空的实例去重。比如同一 ServingGroup 下清空两个 Decode 实例，暂缓两份 Decode 补建。若该 ServingGroup 也清空，则只暂缓一份 ServingGroup 补建。扣减前先排除已提交的创建，同一缺口在不同版本间只扣一次。

Controller 重启后从仍保留的原 Pod 标签、当前控制引用和隔离注解重算范围。残留的 Service 或 PodGroup 不能证明实例仍在。正常解除后按实际缺口补建，超时部分脱管按上述恢复策略处理。

### 4.5 受管成员变化后同步关联资源

第 4.4 节更新受管成员后，Kthena 需要同步使用这些成员的资源。脱管 Pod 可能仍处于 Running，不能等新 Pod Ready 后才清理旧地址或采样对象。

| 关联资源 | 原实例仍在时 | 替换整个实例时 |
| --- | --- | --- |
| Headless Service | 为 Entry 和全成员 Service 的选择器都增加 `modelserving.volcano.sh/name` 条件。脱管时移除该标签，保留两个 Service 的名称和 UID，存活 Pod 无需修改网络配置 | Service 跟随 Role 实例。退出时清理旧 Service，新 Role 实例使用新 Service |
| Pod Discovery 和 RankTable | 按控制引用和 ModelServing UID 排除旧 IP，按实际 rank 和 UID 更新成员，缺员时将 RankTable 标为未完成 | ServingGroup 仍在时更新其发现列表和 RankTable，清理旧 Role 实例的表。更换 ServingGroup 时独立建表 |
| 原生 HPA 和内置伸缩 | Hash 路径为每个 ServingGroup 选择一个 Entry，新增 `scale-owner` 标签供原生 HPA 选择。代表脱管时重选。内置采样单独按控制引用和 UID 过滤 | ServingGroup 未变时保留仍有效的代表。新 ServingGroup 独立选举代表 |
| Volcano PodGroup | ServingGroup 仍在时复用原 PodGroup。新 Pod 按原调度约束加入，已脱管 Pod 不再计入该 PodGroup | 新 Role 实例在原 PodGroup 中使用新 Role ID。替换 ServingGroup 时创建新 PodGroup，确认引用后清理旧资源 |

### 4.6 隔离现场查询

完整脱管后，按原名称或标签查询即可。新建的 Role 实例和 ServingGroup 使用新 ID，不会匹配旧 ID，无需额外过滤 OwnerReference。

**Pod**　按旧 Pod 的完整名称查询。批量查询可在同一条命令中列出多个原名，按上层记录的 UID 核对现场。

```bash
kubectl get pod -n demo model-x7k2p-decode-h4q9m-1-75xhs -o wide
```

**Role 实例**　按原 `role-id` 查询，同时指定原 `group-name`，将结果限定在目标 ServingGroup 内。

```bash
kubectl get pods -n demo -l 'modelserving.volcano.sh/group-name=model-x7k2p,modelserving.volcano.sh/role-id=decode-h4q9m' -o wide
```

**ServingGroup**　按原 `group-name` 查询全部 Role 实例。

```bash
kubectl get pods -n demo -l 'modelserving.volcano.sh/group-name=model-x7k2p' -o wide
```

若操作中断，匹配结果可能仍包含受管 Pod。此时核对控制引用。若存在多次隔离留下的现场，按原 Pod UID 区分批次。

## 5. 性能影响

预计隔离不会显著增加日常协调开销。每个目标 Pod 需要一次修改。发现非计划成员消失时，控制器按需核实原 Pod 并刷新受管成员列表，批量脱管可合并查询。隔离 ServingGroup 的耗时随成员数增长。Pod Hash 正常命名只做本地计算，发现重复成员时增加删除前复核和清理请求。重点压测批量创建、超时后的复查和同一 rank 多次隔离。

## 6. 生产升级与回退

**升级。** 存量 ModelServing 继续使用 Index，不自动改名或重建。先升级 CRD、准入和 Controller，确认各组件支持 Hash 和命名插件后，再开放对应配置。存量服务若要切换模式，需另建负载并迁移流量。

**回退到只支持 Index 的版本前，必须清理全部 `Hash` 模式的 ModelServing（含启用命名插件的负载），包括已缩到零副本的对象。** 旧控制器无法按 Hash 身份管理这些对象。只删除隔离注解、清空 Pod 或将副本缩零都不满足回退条件。

1. 停止发起隔离和新建 `Hash` 负载，结束在途任务，清除残留请求。
2. 对仍在服务的负载，先新建兼容目标版本的负载并切流，再由当前版本删除不兼容的 ModelServing。已脱管的现场单独核实，不随原负载自动清理。
3. 确认集群内没有目标版本无法管理的对象，再回退控制器及相关配置。若目标版本支持 Hash 但不支持命名插件，需先迁出并清理启用了该插件的负载。无法完成迁移时保留当前控制器。

## 7. 测试建议

- **升级兼容。** 存量 Index 负载升级后 UID 和名称不变。在 Hash 下分别关闭和启用命名插件，验证扩缩容、滚动升级、回滚和恢复。模式不可原地切换。
- **分层增量计算。** 按第 4.1 节的 100 个 ServingGroup、1,000 个 Decode 实例构造场景。分别模拟缺少一个 Worker、整个实例消失和主动隔离，核对动作选择、重算范围及全局计数，并与重启后全量重建的结果对照。
- **状态机与隔离。** 验证同一轮只派发一类动作。构造目标缺员、目标清空、其他 ServingGroup 同时故障三种情况，确认暂停的 Scale 不阻塞可执行的 Repair，解除后无需新 Pod 事件也能补建。
- **滚动语义。** 分别在启用和关闭命名插件时验证增大分区触发灰度回滚、稳定版晋升、连续发布和滚动中扩缩容。验证连续发布示例中 Index 可保留 A、B、C，Hash 最终仅保留 A、C。按 4.1 节三副本示例核对首个新版 UID 最终保留，新实例未 Ready 时不提前删除旧实例。
- **三种隔离。** 按 3.2 节验证各恢复策略和命名模式。逐项核实 4.4 节的原 Pod UID、实际补建层级和数量，覆盖仅含一个 Pod 的 Role 实例和仅含一个 Role 实例的 ServingGroup。
- **错过整笔请求。** 在两轮调谐之间完成注解增删及 Role 全部脱管。使用 `None`，分别验证控制器持续运行、缓存只同步一个 Pod、换主后首次观察，均应分配新 Role ID。对照直接删除全部 Pod 的原有行为，验证核查失败时不会误补建。

- **分批脱管。** 分别在移出首个和最后一个成员后暂停操作。验证目标范围无提前删除、无提前补建，其他实例仍可恢复。ServingGroup 隔离时不在原 ServingGroup 补建 Role 实例。
- **跨实例批量隔离。** 按 4.3 节的名单验证三个相同 rank 独立暂停、整批共用一个截止时间、最后一个失败不续期。覆盖同池清空两个 Role、另一 ServingGroup 整体清空、无关 rank 同时丢失和中途换主。核对每个副本池的实际补建数量与新旧 ID。空名单、重复名称、混填 `name` 和 `names`、跨 ModelServing 均不发起脱管。
- **请求互斥与耗时。** 对同一 ModelServing 并发提交两笔独立请求，验证上层服务通过资源版本条件避免覆盖。按 1、8、32 个 Pod 分别统计脱管耗时、解除到首次补建耗时、补建到 Ready 耗时。注入上层中断，对比超时前后的恢复行为。

- **超时和重启。** 覆盖默认时长、指定超过 300 秒、提前解除、部分脱管后中断、换主重新计时、无新事件时到期唤醒和清键失败。验证携带过期资源版本的清理请求被拒绝，同一目标重复隔离时上一笔重试已经结束。
- **Pod Hash。** 分别覆盖 Entry、Worker、超长名称、同一 Role 同时缺两个 rank、手动删除和连续隔离。检查启动参数、hostname、Service UID 以及驱逐校验，确认两个 rank 不会共用重试名称。
- **超时恢复。** 分别覆盖未脱管、部分脱管和全部脱管。验证部分脱管时按第 3.2 节允许的策略恢复，普通 Hash 配合 `None` 遇同名占用时报告阻塞，所有分支均保留已脱管 UID。
- **创建重试。** 注入响应丢失和重试同名冲突，核实同一进程的重试始终使用首次名称。已落库后重启应识别现有成员。复现第 4.2 节的在途换主窗口，分别让两个创建请求先落库，确认按实际创建顺序保留成员。
- **重复 rank 收敛。** 覆盖 Entry、Worker、三个同 rank 成员、删除超时后再次换主和 Ready 翻转。确认只清理多余受管 UID，不删除现场、不误触发整实例恢复。验证版本冲突时停止自动清理，保留对象同时消失时按真实缺口恢复。
- **关联资源。** 分别开关 Headless Service，覆盖保留和移除 `name` 的两条事件路径。检查服务地址、RankTable、HPA 代表、内置采样及 原 Volcano PodGroup 成员。
- **异常与回退。** 注入在途删除、GPU 不足、目标并发缩容。验证旧版本上线前能发现不兼容对象，包括零副本且启用了命名插件的 Hash 负载。
