# ModelServing 一键故障隔离设计方案

## 1. 需求概述

推理服务发生故障时，自动恢复可能先删除故障 Pod，排障人员就失去了现场。直接关闭恢复又可能让服务一直缺少副本。

**一键故障隔离允许保留原 Pod，同时让 Kthena 创建替代副本。** 上层服务选定现场，解除这些 Pod 与 ModelServing 的管理关系（下称“脱管”）。原 Pod 仍在集群中，Kthena 只管理剩余成员和新建的副本。

以一次 Role 实例隔离为例。ServingGroup `model-x7k2p` 中，`decode-h4q9m` 的 Worker 发生故障。上层服务保留该实例的 Entry 和 Worker，Kthena 在同一个 ServingGroup 内创建 `decode-r8n3v`。Prefill 实例保持不变。

![Role 实例隔离前后。ServingGroup 身份不变，故障 Decode 实例脱管，新 Decode 实例接替它。](images/pod-isolation/role-isolation-pods.png)

## 2. 需求分析

### 2.1 目标（Goals）

- 支持一次选择单个 Pod、一个 Role 实例或一个 ServingGroup，保留所选范围内的原 Pod。
- 批量脱管过程中，避免 Kthena 提前删除其余目标成员或补建刚脱管的成员。
- 隔离结束后，Kthena 自动补齐期望副本。已脱管 Pod 退出受管副本统计和内部服务发现。

### 2.2 非目标（Non-goals）

隔离只解除 Kthena 的管理关系，不冻结进程，也不提供网络隔离。外部路由、推理引擎通信和业务恢复由使用方处理。节点故障、容器重启和外部删除仍可能影响现场。

### 2.3 同类方案分析

[ReplicaSet 支持将单个 Pod 移出副本集合并自动补齐](https://kubernetes.io/docs/concepts/workloads/controllers/replicaset/#isolating-pods-from-a-replicaset)。具体改哪个标签取决于 ReplicaSet 的 [`spec.selector`](https://kubernetes.io/docs/concepts/overview/working-with-objects/labels/#label-selectors)。例如 `matchLabels` 要求 `app: inference`，删除故障 Pod 上的 `app` 标签或将值改为 `debug`，该 Pod 就不再匹配。期望副本数不变时，ReplicaSet 会创建一个新 Pod。

ModelServing 需要处理三层关系。一个 ServingGroup 内可以有多个 Role 实例，一个 Role 实例又包含 Entry 和 Worker。隔离一个 Worker 时，只缺一个成员。隔离整个 Role 实例时，移出最后一个成员才会缺一个实例。隔离整个 ServingGroup 时，即使其中某个 Role 实例先被清空，也不能在原 ServingGroup 内重建它。因此上层服务必须在修改第一个 Pod 前声明完整隔离范围。

### 2.4 需求约束

- 同一个 ModelServing 同时只允许一笔隔离请求，每笔只选一个目标。上层服务须串行执行，上一笔的脱管、清理和重试都结束后，才能再次发起。
- 目标正在删除、扩缩容或滚动升级时，不发起隔离。隔离期间，上层服务避免对目标执行这些操作或改变恢复策略，包括自动伸缩。Kthena 不锁定整个 ModelServing，无关实例仍可正常处理。

## 3. 解决方案

### 3.1 用户故事

- **US-1**　作为运维人员，我希望只保留故障 Worker，避免替换同一实例的其他健康成员。
- **US-2**　作为运维人员，我希望保留一个 Role 实例的 Entry 和全部 Worker，排查多机协同故障。
- **US-3**　作为运维人员，我希望保留整个 ServingGroup，联合排查 Prefill、Decode 等角色之间的故障。

### 3.2 功能规格

`Index`（默认）不支持隔离。`Hash` 支持 Role 实例和 ServingGroup 隔离。在 `Hash` 下启用 `pod-hash` 插件后，额外支持单 Pod 隔离。

**恢复粒度 ≤ 隔离粒度。** 隔离期间只暂停所选目标。若故障恢复会重建更大的范围，目标之外的健康成员也可能被意外删除。上层服务在发起前同时检查命名模式和 `spec.recoveryPolicy`。

| 隔离目标 | 允许的恢复策略 | 限制原因 |
| --- | --- | --- |
| Pod | `None` | 仅补缺失成员，避免故障恢复连带重建同一 Role 实例的其他 Pod |
| Role 实例 | `None`、`RoleRecreate` | 恢复范围最多覆盖这个实例，不影响同一 ServingGroup 的其他实例 |
| ServingGroup | `None`、`RoleRecreate`、`ServingGroupRecreate` | 三种策略的恢复范围都在目标 ServingGroup 内 |

`None` 关闭主动故障恢复，仍会补齐缺员。默认策略为 `RoleRecreate`。例如即使启用了 `pod-hash` 插件，在默认策略下也不能只隔离 Worker，因为故障恢复还会重建同一实例的 Entry。

### 3.3 风险与设计约束

**自动恢复可能先于隔离开始。** 假设采用 `RoleRecreate`，Worker 故障后，Kthena 已向 API Server 发出删除同一实例 Entry 的请求。此时上层服务才写入 Role 隔离注解。即使写入返回 HTTP 200，先前的删除仍可能成功，原 Entry 的现场就无法保留。

上层服务发现原 Pod 已进入删除状态或 UID 改变时，应停止后续操作并报告实际保留结果。可提前将 `spec.template.restartGracePeriodSeconds` 设为正值，为处理不健康 Pod 留出时间。该宽限期不延迟 Pod 已被删除后触发的恢复。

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

**待评审 · 换主时旧创建请求仍在途。** 已落库的 Pod 可通过受管成员快照恢复。若旧请求尚未落库，新 Controller 看不到原进程的随机名称，可能为同一 rank 创建另一个 Pod。两个请求都成功时，当前快照校验会报 `conflicting member`，阻塞该 ModelServing 的正常调谐。此窗口的处理方案暂未确定，本文不承诺跨重启的在途创建幂等，也不预设自动删除策略。

### 4.3 上层服务如何发起、执行和解除隔离

#### 第一步　在 ModelServing 上声明目标

建议使用一个 `workload.kthena.io/fault-isolation` 注解。`scope` 指定粒度，`name` 指定具体对象。仅 `scope` 和 `name` 必填，`timeoutSeconds` 可选。以下三种写法任选其一。

**Pod**　`name` 直接取 Pod 的 `metadata.name`。上层服务另行记录原 UID，逐个修改时校验。

```yaml
metadata:
  annotations:
    workload.kthena.io/fault-isolation: '{"scope":"Pod","name":"model-x7k2p-decode-h4q9m-1-75xhs"}'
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

`timeoutSeconds` 由上层服务指定，省略时默认 120 秒。上层服务从发送请求起计时，Kthena 从首次读到该请求起计时。正常完成立即解除，无需等到超时。

#### 第二步　逐个修改目标 Pod

上层服务先记录目标 Pod 清单，确认没有其他隔离请求后写入注解。写入成功且返回内容与请求一致，即可开始脱管，无需 Kthena 回写确认。每次修改前确认注解值未变且未超时，并核对原 Pod UID 和归属，在同一次 Patch 中删除适用字段。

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

#### 示例 · 同一个 Worker 故障下的三种隔离选择

沿用第 4.1 节示例一，启用 `pod-hash` 插件，每个 ServingGroup 另有一个 Prefill 实例。假设当前没有版本变更。

这次 `model-x7k2p` 中的 `decode-h4q9m` 出现故障。**与第 4.1 节中 Worker 已经丢失的情况不同，这次故障 Worker 仍在，能够保留现场。** 上层服务选择隔离范围，记录目标 Pod 的名称和 UID，向 ModelServing 写入对应注解。写入成功后即可逐个脱管。

以下三种选择从同一个故障现场分别开始。先看只处理 Worker 的结果，再看扩大隔离范围后，哪一步会改变控制器的决策。

##### US-1 · 只保留故障 Worker

上层服务指定 `scope=Pod`，按原 Pod 名选择 Worker 1。按第 4.3 节移除它的控制引用和适用的关联字段后，原 Pod 仍占用名称 `model-x7k2p-decode-h4q9m-1-75xhs`。

控制器从原 Pod 标签定位对应的 ServingGroup、Role 实例和 rank。Entry 仍受管，局部汇总结果与第 4.1 节相同，10 个 Decode 实例都在，仅缺 rank 1。区别在于这次有有效隔离请求，控制器暂缓该 rank 的 `Repair`。上层服务删除隔离注解后，下一轮 `Observe → Repair` 创建 `model-x7k2p-decode-h4q9m-1-k8f2d`。新旧 Worker 名称不同，原 Entry 的 UID 和 Role ID 都不变。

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

**如果上层服务中途中断，补建层级取决于已经完成的脱管操作。** 例如 US-2 在第②步后超时，Entry 仍受管，只补 Worker，结果与 US-1 相同。如果在第③步后超时，原实例已经清空，就补一个新 Decode 实例。控制器不会替上层服务继续脱管。

#### 单成员与控制器重启

**暂停只在实际缺口所在层生效。** 单 Pod 脱管使 Role 实例清空时，按 Role 实例暂缓一份。若同时清空 ServingGroup，则只在 ServingGroup 层暂缓一份。扣减前先排除已提交的创建，同一缺口在不同版本间只扣一次。

Controller 重启后从仍保留的原 Pod 标签、当前控制引用和隔离注解重算范围。残留的 Service 或 PodGroup 不能证明实例仍在。主动解除和超时都按最新期望和实际受管成员补建。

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

**Pod**　按旧 Pod 的完整名称查询。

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

预计隔离不会显著增加日常协调开销。隔离期间每个目标 Pod 需要一次修改，隔离 ServingGroup 的耗时随成员数增长。Pod Hash 正常命名只做本地计算。重点压测批量创建、超时后的复查和同一 rank 多次隔离。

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
- **分批脱管。** 分别在移出首个和最后一个成员后暂停操作。验证目标范围无提前删除、无提前补建，其他实例仍可恢复。ServingGroup 隔离时不在原 ServingGroup 补建 Role 实例。
- **超时和重启。** 覆盖默认时长、指定超过 300 秒、提前解除、部分脱管后中断、换主重新计时、无新事件时到期唤醒和清键失败。验证携带过期资源版本的清理请求被拒绝，同一目标重复隔离时上一笔重试已经结束。
- **Pod Hash。** 分别覆盖 Entry、Worker、超长名称、同一 Role 同时缺两个 rank、手动删除和连续隔离。检查启动参数、hostname、Service UID 以及驱逐校验，确认两个 rank 不会共用重试名称。
- **创建重试。** 注入响应丢失和重试同名冲突，核实同一进程的重试始终使用首次名称。已落库后重启应识别现有成员。另行复现第 4.2 节的在途换主窗口，记录重复 rank 和调谐影响，作为待决项。
- **关联资源。** 分别开关 Headless Service，覆盖保留和移除 `name` 的两条事件路径。检查服务地址、RankTable、HPA 代表、内置采样及 原 Volcano PodGroup 成员。
- **异常与回退。** 注入在途删除、GPU 不足、目标并发缩容。验证旧版本上线前能发现不兼容对象，包括零副本且启用了命名插件的 Hash 负载。
