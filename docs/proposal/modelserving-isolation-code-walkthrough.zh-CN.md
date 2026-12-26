# ModelServing 故障隔离技术设计 · Hash 控制器改造、Pod 命名与重启恢复

配套[联合评审稿](./modelserving-isolation-protocol.zh-CN.md)。以 [028 双模式设计，固定提交 505f9a8](https://github.com/VanderChen/kthena/blob/505f9a865627424f78a31e3b8eeebad9353c271d/docs/proposal/modelserving-deployment/README.md) 为基础。本文给出拟改动和验证方法，本地源码链接指向当前 Index 实现，只用于定位原有假设。

## 1. 结论与保证范围

**Hash 模式下由内置 `pod-hash` 插件生成随机后缀。** 同一进程内重试复用原名，换主后按逻辑成员恢复，允许短暂超量。第 4 节描述基于 Hash Controller 的拟议改动，配置和示例见[评审稿第 4.2 节](./modelserving-isolation-protocol.zh-CN.md#42-pod-hash-随机命名与创建重试)。

| 问题 | 设计结论 |
| --- | --- |
| 旧请求超时，换主后还能创建吗 | 按受管成员快照判断。旧请求迟到导致同一 rank 重复时，只清理可核实的多余受管对象 |
| 整个 Role 身份改变怎么办 | 不同 Role 实例分别计数，由实例池处理超量。已脱管现场始终排除 |
| 需要保存什么 | 复用 MS 的模式、暂停注解以及现有 Pod、PG、Service、历史。上层服务沿用自己的任务记录保存原 UID 清单。Kthena 不新增 ConfigMap、Lease、CRD、创建流水、状态游标或每个 rank 的代际号 |
| 完全没有上层任务记录行不行 | 单靠一个 Role 路径无法还原操作前的全部 UID，也无法区分已被外部删除和从未存在。可以重算当前缺口，无法承诺逐个核实原现场 |

[028 生命周期](https://github.com/VanderChen/kthena/blob/505f9a865627424f78a31e3b8eeebad9353c271d/docs/proposal/modelserving-deployment/lifecycle.md#L11-L21) 为组和 Role 分配 128 位实例 ID，名称中的短串初始取 12 位。Pod 名止于 rank。整 Role 退出会换 Role ID，因此通常不冲突。单独保留 Worker 时，原 Role 仍在，原名一直被占用。直接对原名做一次固定散列也会撞名。因此由插件为新 Pod 随机命名，按成员身份做数量判断。

## 2. 控制器改造全景

### 2.1 先确定基线和写入边界

本地 `fe47924a` 使用 Index 路径。[028 的实现地图](https://github.com/VanderChen/kthena/blob/505f9a865627424f78a31e3b8eeebad9353c271d/docs/proposal/modelserving-deployment/implementation.md#L10-L30) 以已有部分 Hash 实现的 `997189da1` 为对照。其 `hash_*.go`、`inplace/state.go`、`bootstrap/admitter.go` 等在本地对应目录尚不存在。下文的 Hash 文件与函数名表示目标设计。落地前需逐项确认基础代码已引入或补齐，不能把提案中的“保留”视为本地已经具备。

当前 [syncModelServing](../../pkg/model-serving-controller/controller/model_serving_controller.go#L652) 先恢复删除计划、处理版本和可用性，再检查故障、同步组数量，并根据滚动粒度安排 Role 同步与更新。[Pod 回调](../../pkg/model-serving-controller/controller/model_serving_controller.go#L352) 和[宽限期处理](../../pkg/model-serving-controller/controller/model_serving_controller.go#L2332) 也能推进恢复。只替换创建函数会留下旧路径发出的删除和补位。

```text
共享控制器、Informer 和工作队列
  ├─ Index 或未指定模式
  │    原事件处理、序号 Store、序号补洞、原版本计划和状态写回
  └─ Hash（可选 pod-hash 插件）
       子资源事件、宽限到期、暂停到期只唤醒所属 MS
       每个 MS UID 仅允许一轮协调决策，不同 UID 可并行
       同一轮先读取和规划，再统一执行，最后发布状态
```

`spec.replicaIdentity` 取值为 `Index` 或 `Hash`，缺省为 `Index`。仅在 Hash 下允许启用 `pod-hash`，不增加第三种枚举。插件覆盖所有 Entry 和 Worker，创建后配置不可变。

分派必须早于 Index 的删除续办、序号清理和状态写入。子对象按真实控制引用和父 UID 查找所属模式，禁止通过名字猜分支。脱管事件通过旧引用唤醒原 MS。MS 删除或失租时停止派发，清除该 UID 的进程内状态。迟到回执不能用于同名新 MS。

### 2.2 目标模块与实现范围

| 模块 | 本地起点 | Hash 目标行为 |
| --- | --- | --- |
| API、准入和兼容 | [ModelServingSpec](../../pkg/apis/workload/v1alpha1/model_serving_types.go#L60)、[校验](../../pkg/model-serving-controller/webhook/validator.go#L130) | 增加不可变 `spec.replicaIdentity`，缺省 Index。同步 CRD、生成客户端、准入、权限和父控制器写入。Hash 固定滚动粒度，LWS 继续 Index。校验插件作用范围及顺序。旧版回退前清理目标版本不能管理的 MS，含零副本对象 |
| 实例索引 | [组同步](../../pkg/model-serving-controller/controller/model_serving_controller.go#L847)、[Role 同步](../../pkg/model-serving-controller/controller/model_serving_controller.go#L1142) | `hash_snapshot` 以 MS UID、组 ID、角色名、实例 ID、rank 建索引。一个物理 Pod 另看 UID。每轮快照与跨轮在途记录分开，重启后用实物和可信标记重建 |
| 数量、分区与依赖 | [序号补洞](../../pkg/model-serving-controller/controller/model_serving_controller.go#L3292)、[Role 协调](../../pkg/model-serving-controller/controller/role_rolling_update_coordinator.go#L90) | `hash_pools` 按滚动层计算版本份数。组滚动用 MS 下的组池，Role 滚动用每组每角色的实例池。分区按份数保留稳定版，不能用序号比较。联动检查启动依赖和升级偏差 |
| 恢复和原地更新 | [故障处理](../../pkg/model-serving-controller/controller/model_serving_controller.go#L2230)、[删除事件](../../pkg/model-serving-controller/controller/model_serving_controller.go#L2427) | `hash_recovery` 区分真实故障、初建未齐、控制引用移除和已批准退出。宽限到期重新核实。原地更新从目标版本、原 UID 和容器状态判断完成，更新期间冻结该单元内部子扩缩 |
| 排序和执行 | [缩容](../../pkg/model-serving-controller/controller/model_serving_controller.go#L3318)、[删除计划](../../pkg/model-serving-controller/controller/pod_deletion.go) | `hash_plan` 先判断组去留再选动作，`hash_write` 统一复核和派发。退出只续删原范围内已确认的 UID，迟到成员重新评估。新组按实际启动模板检查调度和冷启动容量 |
| 辅助资源与插件 | [PodGroup](../../pkg/model-serving-controller/podgroupmanager/manager.go#L246)、[Headless Service](../../pkg/model-serving-controller/plugins/headless_service_plugin.go#L56) | PG 跟随组身份，Role 专用 Service 跟随完整实例身份。只读阶段检查差额，执行阶段按 owner 和引用创建或清尾。RankTable、发现、日志和监控使用同一套身份解析。具体影响见第 5 节 |
| 版本和状态 | [历史解析](../../pkg/model-serving-controller/controller/revision_resolver.go)、[状态写回](../../pkg/model-serving-controller/controller/model_serving_controller.go#L2985) | 按单元已应用历史判断成员布局，按完整组计算版本数量，按可服务能力计算可用组。发布中、普通推进、收敛分别投影到 UpdateInProgress、Progressing、Available。独立 Role 或协调分量满足条件后才晋升稳定版本 |

[028 的六项约束](https://github.com/VanderChen/kthena/blob/505f9a865627424f78a31e3b8eeebad9353c271d/docs/proposal/modelserving-deployment/constraints.md) 也要纳入基础回归。除固定滚动粒度、协调角色共同晋升、原地更新局部冻结外，还要覆盖协调与显式 gang 冲突、净扩容不受换版偏差限制、纯扩缩和同版修复不借滚动预算、运行时分区不超过当前副本数、零副本角色不阻塞在服角色晋升。重启不依赖额外的历史配额注解。

### 2.3 一次 Hash 协调中的隔离改动

按 [028 七阶段执行顺序](https://github.com/VanderChen/kthena/blob/505f9a865627424f78a31e3b8eeebad9353c271d/docs/proposal/modelserving-deployment/implementation.md#L187-L228)，隔离复用同一条决策链。第 3 节给出缺口计算和超时规则。

| 阶段 | Hash 基础逻辑 | 隔离接入点 |
| --- | --- | --- |
| 0 根校验 | 重新读取 MS，校验 UID、模式和删除状态 | 解析暂停路径和时长，按本任首次观察时间判断是否到期 |
| 1 读取快照 | 汇集成员、历史、专用资源和退出证据 | 将脱管现场与受管成员分开，保留占名信息 |
| 2 自底向上评估 | rank 推导 Role 完整性，再汇总组状态和版本预算 | 不把已证脱管转成意外丢失，不创造虚拟容量 |
| 3 判断父组去留 | 区分退出中、可淘汰、需保留 | 允许正常生命周期淘汰目标，禁止借故障恢复扩大删除范围 |
| 4 选择动作类 | 汇总可执行候选，每轮只选一类 | 选类前过滤自动恢复和补缺，避免空动作占用整轮 |
| 5 复核与执行 | 逐项模拟预算、复读目标、批量执行 | 复查暂停、归属和实际缺口，重试同一个 Pod 名 |
| 6 发布与唤醒 | 写回实际状态，按最近期限重新入队 | 合并本地到期唤醒时间和已有唤醒时间，不增加隔离状态账本 |

### 2.4 旧路径中需要绕开的具体假设

| 本地入口 | 旧假设与 Hash 分支改动 |
| --- | --- |
| [MS 更新](../../pkg/model-serving-controller/controller/model_serving_controller.go#L280)、[Pod 更新](../../pkg/model-serving-controller/controller/model_serving_controller.go#L352) | 单改注解可能被过滤。显式比较暂停键的新旧值。Pod 更新同时识别新旧控制引用，给原 MS 入队，不能依赖 Delete 事件 |
| [Pod 同步](../../pkg/model-serving-controller/controller/model_serving_controller.go#L1454)、[成员完整性](../../pkg/model-serving-controller/controller/created_roles.go#L50) | 不把脱管 Pod 当孤儿删除。先分离受管与脱管，再做 rank 去重、完整性和故障判断 |
| [生成名称](../../pkg/model-serving-controller/utils/utils.go#L94)、[按 Role 创建](../../pkg/model-serving-controller/controller/model_serving_controller.go#L3428) | 原逻辑能按序号生成 Entry 和 Worker 全部名字。Hash 先确定实际缺失的 rank 集合，同一次创建重试沿用首次提交的名称 |
| [处理同名](../../pkg/model-serving-controller/controller/model_serving_controller.go#L3516) | 原分支有标签匹配且非当前 owner 时调用删除的路径。Hash 必须在此之前独立分流，禁止对保留现场调用 deleteConflictingPod |
| [Ready 判断](../../pkg/model-serving-controller/controller/model_serving_controller.go#L2544)、[RankTable](../../pkg/model-serving-controller/plugins/ranktableutil/sync.go#L347)、[发现](../../pkg/model-serving-controller/plugins/pod_discovery.go#L124) | 由同一份受管成员索引返回真实 Pod 名、UID、IP，不用拼出的确定名反查，不凭标签和 Running 判定归属 |
| [滚动意图](../../pkg/model-serving-controller/controller/rollout_intent.go#L34) | 仅比较 generation 不能发现暂停变化。对受影响的写入再读 MS 和目标实物，校验 UID、请求值、期望与当前归属 |

保留 Index 路径。按 [028 协调入口](https://github.com/VanderChen/kthena/blob/505f9a865627424f78a31e3b8eeebad9353c271d/docs/proposal/modelserving-deployment/implementation.md#L185-L229) 把隔离接入同一轮 Hash 决策。禁止新增一个独立的隔离控制器与原扩缩容路径并行创建。

## 3. 隔离如何改变原有恢复路径

### 3.1 读入请求与现场

[评审稿 4.2 和 4.3](./modelserving-isolation-protocol.zh-CN.md) 分开定义创建配置和单次请求。普通 Hash 支持 Role 和 ServingGroup 隔离。启用 `pod-hash` 且 `recoveryPolicy=None` 时，支持单个和批量 Pod 隔离。只用 `workload.kthena.io/fault-isolation` 传递当次请求，无需回写确认。

**目标格式。** [Kubernetes HPA](https://kubernetes.io/docs/tasks/run-application/horizontal-pod-autoscale-walkthrough/) 用 `scaleTargetRef` 的 kind 和 name 定位对象，[Chaos Mesh](https://chaos-mesh.org/docs/define-chaos-experiment-scope/) 支持按命名空间和 Pod 名指定故障实验对象。这里由 MS 确定命名空间，逻辑 Role 和组没有独立 CR，用 `scope` 选择粒度。`name` 和 `names` 必须且只能提供一个，后者仅供 Pod 批量隔离使用。

- `ServingGroup` 直接用完整 group-name。`Role` 用 `<group-name>/<role-id>`，按两个完整标签等值匹配，不按连字符拆 Hash，也不用角色名批量选取。保留这两个标签，目标清空后仍能识别原组和实例。角色名取原成员的 role 标签。
- 批量 Pod 的 `names` 是非空数组，元素为不重复的完整 Pod 名。上层发起前校验所有目标的命名空间、控制引用及 MS UID。允许跨 Role 和 ServingGroup。名单一次写全，整笔共用一个截止时间、一次解除。逐项核对 UID，不授权同名替代对象。
- `Pod` 按完整物理名 GET，包括短名回退场景。从对象的受保护标签取得组、Role 和 rank。上层按原 UID 条件修改。换主后即使已脱管，也能从保留的原 Pod 还原路径。已脱管时核验原 UID 和受保护的身份标签。若现场被外部删除且无法再确定原路径，报告现场丢失，不从 Pod 名猜 rank 或扩大暂停范围。读取错误则重试。
- 上层首次写入前确认每个目标存在且唯一，按原 UID 清单操作。清空后控制器不能要求目标仍有受管成员才接受暂停。同一 MS 的操作由上层串行执行，上一笔的在途修改和清理重试结束后再开始下一笔。

- 上层服务在发起前检查 MS UID、模式、角色存在性、完整路径、目标 UID、当前受管范围及策略。`None` 允许三种粒度，`RoleRecreate` 允许 Role 和组，`ServingGroupRecreate` 只允许组。仍遵守 [028 的组合限制](https://github.com/VanderChen/kthena/blob/505f9a865627424f78a31e3b8eeebad9353c271d/docs/proposal/modelserving-deployment/contract.md)，例如 RoleRollingUpdate 不能搭配 ServingGroupRecreate。暂停键通过条件写防止覆盖。上层服务按评审稿 2.4 避开同范围的扩缩容、滚动升级和目标退出，不依赖 Webhook 判断发布进度或拦截这些操作。
- 给可信上层服务开放最小例外。仅在匹配暂停目标时，允许同一 Patch 移除当前 MS 控制引用、原 PodGroup 关联和存在的本 MS 代表标签。启用 Headless Service 时同时移除 `modelserving.volcano.sh/name`。使用更新前的 name 和控制引用核验身份，继续保护完整组 ID、Role ID、rank 等身份标签、禁止伪造无主的相同身份对象、禁止任意改挂。普通用户不能靠复制标签制造可跳过的占名现场。准入不可用或无法保证这项约束时关闭入口。
- 读取包括终止中和 Failed 的 Pod、PG、专用 Service、历史及本进程未决请求。使用控制引用的 GVK、名称、UID 确认归属。按全量身份索引受管成员。脱管现场只参与占名和引用核实，不参与计数、删除、故障判定、发现或版本信用。
- 脱管后原 owner UID 已不可见。随机后缀无法证明归属。核对原 UID、受保护的实例标签与脱管结果，任何无法确认归属的对象均不得自动删除。

### 3.2 沿用 028 的统计，只过滤当前允许发起的动作

**暂停键包含 `scope`、`name` 或 `names`，以及可选的 `timeoutSeconds`。** 暂停是否有效不比较 Generation。仍沿用原有写前校验，Spec 变化使本轮旧计划作废，下一轮继续读取同一个暂停请求。MS 仅修改注解也要入队。不能用 `observedGeneration` 推断是否已完成隔离。

[028 根状态机](https://github.com/VanderChen/kthena/blob/505f9a865627424f78a31e3b8eeebad9353c271d/docs/proposal/modelserving-deployment/state-machine.md#L70-L94) 先筛选可执行动作，再从 Resume、Scale、Repair、Roll 中选一类。必须在选择前去掉被暂停的候选，否则每轮可能都选中一条不能执行的 Scale，饿死其他实例的 Repair。

| 阶段 | 本轮处理 |
| --- | --- |
| 读取与分类 | 重读 MS 和原目标成员。先核实控制引用，已脱管 UID 不再产生普通丢失事件，取消它未提交的恢复动作。保留真实的终止、失败、缺员和未决写证据 |
| 已提交动作 | 按原 UID 核清已发请求、删除标记和原地更新。暂停不撤销旧承诺，也不授权扩大删除范围。上层服务发现目标已退出时核对现场并终止本次任务 |
| 父级去留 | 沿用 028 的退出、可淘汰、保留分类。暂停不强制保留旧组。仅在仍需保留的组上生成子动作 |
| Repair 与成员补齐 | 过滤目标的主动故障恢复及补缺。覆盖 Lost、Build 和初建续齐等创建入口。Pod 级以原 UID 限定原对象，以完整父路径和 rank 限定补位，不能拿旧 UID 匹配待创建的新 Pod |
| Scale | 先按下表确定局部净新增上限。只限制新发起的补缺，不改退出候选，不改已提交的预约 |
| Roll 与删除 | 沿用原版本配额和退出规则。正常换版、缩容、删除不受暂停保护。涉及旧现场的删除仍须核实当前控制引用和 UID |
| 执行与发布 | 每批写前重查请求值、MS UID、当前归属及期望。暂停键变化或本地计时到期即放弃未发送的受影响动作并重算。状态按实物发布，暂缓的缺口不算 Ready，不触发版本晋升 |

#### 将批量目标映射到 rank 和副本池

单个 Pod 也按一个元素的名单处理。按 MS UID 隔离请求上下文，以 `(group-instance-id, role-instance-id, rank)` 建集合，另存原 Pod 名和 UID 供核实。各目标共享 MS 上同一条计时记录。换主时按原名单和仍保留的 Pod 重算，不重置单个成员的计时。

- [collectCandidates](https://github.com/VanderChen/kthena/blob/1e8a1a24bc91c7ef2f39859c1ee17b95f4f6cf96/pkg/model-serving-controller/controller/hash_batch.go#L173-L195) 只为仍有可补 rank 或需要同步 Service 的实例生成 `ensureReplica`。在 [ensureMembers](https://github.com/VanderChen/kthena/blob/1e8a1a24bc91c7ef2f39859c1ee17b95f4f6cf96/pkg/model-serving-controller/controller/hash_write.go#L449-L516) 的 rank 循环中再次跳过目标，避免同一 Role 的非目标成员无法补建。
- 按 [poolKey](https://github.com/VanderChen/kthena/blob/1e8a1a24bc91c7ef2f39859c1ee17b95f4f6cf96/pkg/model-serving-controller/controller/hash_batch.go#L262-L267) 汇总已确认清空的实例。在 `groups` 池按完整 ServingGroup ID 去重。仅对仍存续的 ServingGroup，在 `groupID/roleName` 池按完整 Role 实例 ID 去重。每轮根据实际受管成员重算，不能累加事件次数。
- 一笔请求中可同时有缺 rank、缺 Role 和缺 ServingGroup 三类情况。聚合时先判断父级是否已清空，避免对同一缺口重复扣减。统一解除后仍由原状态机选择每轮的动作类别。

#### 每个缺口只在实际所在层处理一次

使用 [028 原有数量计算](https://github.com/VanderChen/kthena/blob/505f9a865627424f78a31e3b8eeebad9353c271d/docs/proposal/modelserving-deployment/rollout.md#L66-L112)。`N` 为池的期望数量，`C` 含已受管实例、已预约创建和原地更新，`G` 是已批准的待补份额。原始净缺口 `H = max(0, N − ΣC − ΣG)`。先核清终止成员和未决写，未查清时等待，不能按零成员处理。

| 暂停目标与本轮观察 | 执行限制 |
| --- | --- |
| 无暂停，或本池与目标无关 | 仍允许按原算法补至多 H 份 |
| 组仍在，隔离整个组 | 禁止在该组新发起所有子 Role 和 rank 补缺。其他组不受影响，组池不扣缺口 |
| 组仍在，隔离的 Role 还有成员 | 过滤这个实例全部 rank 的恢复和补齐。同名 Role 池的其他实例仍按原规则处理 |
| 组和 Role 仍在，隔离一个或多个 Pod | 仅过滤选中的 rank，不扣 Role 或组的净缺口 |
| 组仍在，同一池有 D 个 Role 实例因脱管清空 | 该组同名 Role 池最多新增 `max(0, H − D)` 份 |
| 有 D 个 ServingGroup 因脱管清空 | 不再生成这些组的子动作。MS 的组池最多新增 `max(0, H − D)` 份 |

D 是本池内去重后的暂缓份数。例如一个组缺 3 个 Decode，其中 2 个因隔离清空，仍可补 1 个。另一组整体清空只占组池 1 份，不改变前一组的计算。

H 已包含其他预约，不能额外增加虚拟 W、Q 或 G。上限在整个池内共享，不能给每个版本各扣一次。实际派发仍受原版配额、容量、依赖和并发约束限制。所选动作获批后立即更新本轮计数。若目标路径下出现不在原清单中的新受管 UID，上层服务暂停后续 Patch 并核实，不能将其并入原现场。原组清空时仅剩的 PG 或 Service 不证明实例存在，按原规则核实引用后清尾。

#### 用同一组输入复算重启结果

期望两个 Decode 实例 A、B，暂停 B。以下假设没有在途写或版本变更。

| 观察 | 真实实例 | H | 新增上限 | 处理 |
| --- | --- | ---: | ---: | --- |
| B 还有 Entry | A、B | 0 | 0 | 不恢复 B 的 Worker |
| B 全脱管，A 还在 | A | 1 | 0 | 暂缓一份，重启后结果相同 |
| B 全脱管，A 也因独立故障消失，组靠 Prefill 存续 | 无 Decode | 2 | 1 | 允许补一个 Decode，不能暂停整个池 |
| 解除暂停，已有一个受管 Decode | 一个 | 1 | 1 | 正常分配一个新 Role ID |

重启后以仍有效的暂停键和可核实的资源重算。若控制器错过整次操作，键已解除，直接按第 3.3 节处理。原进程不可见的创建请求仍遵循第 4 节的幂等边界。没有额外的历史副本数、退出账本或版本占位。

#### 并发约束与已知边界

- 上层服务从申请前到解除暂停期间避开相关池的扩缩容和升级，包括自动伸缩。按组发布检查组池，按 Role 发布检查相关组内 Role 池，并覆盖可能删除目标的父级操作。不要只看 MS 顶层副本数。
- 若同池先缩到 1 再扩到 2，控制器可能只看到最终的 2。它无法仅凭当前资源识别中间的缩容，残留暂停可能延迟一份新增。若 Roll 已在执行，也可能通过换版创建绕过 Scale 限制。两者均属于违反并发约束。Spec 变化不使暂停键失效，到期后自动忽略。
- **待验证 · 028 版本预算与隔离动作过滤。** 比如目标为一份 V1、一份 V2，当前刚好达标。V1 脱管后仍有 V1 配额缺口。若实现将这份纯缺员再次作为 Roll 创建候选，过滤 Scale 就会失效。应按动作来源识别同一份补缺，不能将暂缓的净缺口转为新的换版许可。真正的换版仍按 028 执行。测试须覆盖稳定分区和存在多个独立缺口的组合。
- 上层中断后仅在能确认原任务仍有效且未超时时按原 UID 清单续做，不能只凭注解值相同恢复旧任务。若发现并发冲突，停止发新 Patch，核清已发结果和仍受管成员，记录失败或部分完成。确认终止后按第 6 节条件解除。删除键后普通恢复可能删除剩余受管成员，不要误报整批保留成功。

#### 暂停到期机制

**请求只传时长。** `timeoutSeconds` 省略取 120，填写时使用上层指定的正整数秒数，不做业务截断。解码时检查类型与时长转换溢出。无效请求记录原因并走正常协调。无需 Webhook 填充默认值，计时与 `restartGracePeriodSeconds` 独立。

**入口和缓存。** [main 上的 updateModelServing](https://github.com/VanderChen/kthena/blob/1e8a1a24bc91c7ef2f39859c1ee17b95f4f6cf96/pkg/model-serving-controller/controller/model_serving_controller.go#L340-L353) 在 Spec、删除时间和 Volcano 队列注解均未变化时跳过更新。将暂停键的新增、变化、删除纳入入队条件。启动或成为主控制器时遍历现有 MS 入队。按命名空间和名称串行协调，记录 MS UID、注解原始值和本地到期时间。每个有请求的 MS 至多一条记录，生命周期独立于 Pod、Role 和组缓存。即使目标成员全部消失也不能清掉计时。

```text
读最新 MS → 读取失败则保留记录并重试，不根据旧快照执行写操作
          → MS 已删除、UID 已变或键已撤销，丢弃旧记录
          → 新的有效请求，记 deadline = now.Add(有效时长)
          → 原请求仍在，沿用 deadline
             ├─ now < deadline   注册唤醒，按目标过滤恢复及补建
             └─ now ≥ deadline   停止过滤，核实缺口并按 recoveryPolicy 恢复，条件清键
```

1. **计时。** 使用进程内单调时钟。先登记延迟入队，再进入可能提前返回的规划分支。合并 028 既有唤醒时间，取最早值。每次提前醒来都重新安排剩余时间。旧定时器只入队，不能直接清键或补建。重复观察相同注解不续期，其他字段引起的资源版本变化也不续期。观察到注解删除时清除该 UID 的计时记录，即使下一轮协调前又写入相同值。
2. **到期清理。** 每轮最多尝试一次第 6 节的条件删除。成功后使用返回的新对象或重新入队，避免沿用旧资源版本写状态。条件不符则重读并重新规划，不直接替换旧 Patch 的版本号重发。超时或拒绝时保留原 deadline，读回仍是同一请求就按已到期继续 028，并单独退避重试清理，不能因反复清键失败跳过正常恢复。[现有 ClusterRole](../../charts/kthena/charts/workload/templates/kthena-controller-manager/rbac/cluster-role.yaml#L51) 已允许 Patch MS 主资源。
3. **重启。** 丢失领导权即停止写入并丢弃本地计时。新主只看当前对象，键仍在就重新计时，包括上一任清理失败的情况。日志记录本轮首次观察和有效秒数，无需推测上一任已用时间。指定时长无法约束跨任期总时长。
4. **上层服务。** 申请时测试 UID 和资源版本，首次发送即计时。已提交或响应未知的申请先重读，禁止在键消失后重放。每次 Pod Patch 前检查最新 MS UID、完整键值和剩余预算，限制调用时长。到期或遗失起点后停止发新请求，核实在途操作和原 UID。部分脱管超时由 Kthena 处理并清键，上层不抢先清键。MS 和 Pod 之间没有原子提交。
5. **权限边界。** 脱管准入可以检查调用者、请求格式、目标与原归属，无法读取主控制器的内存计时。残留键不能证明仍有时间。该方案依赖可信上层服务遵守本地时限，不提供服务端跨重启强制截止。


**部分脱管超时。** 到期即停止过滤。清键前核对原目标和当前受管成员，对已证实由部分脱管造成的缺口，按当前 `spec.recoveryPolicy` 生成恢复动作。不能只撤销过滤并期待 `losses` 触发恢复，因为已核实脱管的 UID 原本就不会计入意外丢失。计时到期不等同于整批隔离成功，也不授权删除已脱管对象。

- `None` 保留仍受管的成员，按实际缺口补齐。普通 Hash 的固定名称若被现场占用，报告冲突并退避，不调用冲突删除，不提升恢复粒度。
- `RoleRecreate` 对仍存在且受影响的 Role 实例发起正常退出与重建。`ServingGroupRecreate` 对仍存在且受影响的 ServingGroup 执行同一流程。复用既有退出标记与写前校验，已提交的退出不重复发起。已消失的实例通过副本池补齐。
- 未发生脱管时恢复普通调谐，不因超时单独触发删除。全部脱管时按第 3.3 节补齐。清键失败不延长本任暂停，清键后也不得仅凭旧超时记录重放删除。

### 3.3 正常解除或全部脱管后决定补哪一层

![Pod、Role 和整组隔离后的身份变化](images/pod-isolation/compare-targets.png)

#### 在写入丢失记录前核实脱管

以 main 上的 [Hash 源码 1e8a1a24](https://github.com/VanderChen/kthena/blob/1e8a1a24bc91c7ef2f39859c1ee17b95f4f6cf96/pkg/model-serving-controller/controller/hash_snapshot.go#L322-L400) 为基线。连续两轮观察到 UID 消失时，`observe()` 可通过 `losses` 保留空 Role，通过 `anchors` 保留空 ServingGroup。`None` 下原 Role ID 可能被重新加入快照，见 [TestHashLastMemberLoss](https://github.com/VanderChen/kthena/blob/1e8a1a24bc91c7ef2f39859c1ee17b95f4f6cf96/pkg/model-serving-controller/controller/hash_reconcile_test.go#L74-L103)。隔离在这两种记录生成之前分流，普通删除保留原有语义。

1. **保留上轮证据。** 在 `hashMember` 中增加实际 Pod 名，沿用 `state.members` 的 UID 键和完整实例身份。注解变化纳入 MS 更新事件和 `stillCurrent()` 的写前检查。即使本轮读不到注解，也执行成员差分。Pod 删除回调只唤醒协调。
2. **核对旧 UID。** 排除已计划退出的成员。对意外消失的 UID，按原命名空间和名称核实存活对象，结果按第 5.3 节处理。启用 Headless Service 时旧 Pod 可能已移除 name 标签，不能把带该选择器的列表当作删除证据。批量核实可按保留的完整实例 ID 合并查询，再逐个匹配 UID、控制引用及身份。遵守每轮读预算，核实未完成时保留上轮证据，分轮继续。
3. **防止使用半更新的缓存补员。** 首次从缓存发现脱管时，暂缓相关决策，复用 [observePods 的 refreshPods 与 stalePods](https://github.com/VanderChen/kthena/blob/1e8a1a24bc91c7ef2f39859c1ee17b95f4f6cf96/pkg/model-serving-controller/controller/hash_receipts.go#L405-L467) 读取最新受管列表。若已使用实时列表则直接重算。核实完成前不覆盖 `state.members`，不提交本轮丢失记录。实时结果与核查矛盾或读取失败时重新观察。
4. **分类后提交。** 确认脱管的 UID 不产生 `losses` 或 `anchors`。确认因脱管清空时，在恢复空实例之前移除对应的旧身份保留记录，仍有受管成员的父级不受影响。若同一范围还有真实丢失或在途操作，分别核实，不能因一个 UID 脱管就清掉整组的故障证据。部分脱管超时仍按第 3.2 节处理。

换主后若注解已清除且历史快照为空，直接按受管成员计算缺口。只有旧现场的标签无法证明先前的控制关系，不能据此接管、删除或恢复旧身份。整个方案不新增持久化记录，也不要求上层等待控制器确认。

#### 根据剩余受管成员确定补建层级

先核清终止成员、可信操作承诺和未决创建。按最新期望及父级去留过滤无需保留的实例，再按下表从上往下判断。受管的 Failed、Pending 和暂时未就绪仍是存在证据。

| 当前证据 | 脱管后的处理 | 典型场景 |
| --- | --- | --- |
| 组内无受管成员 | 释放旧组身份。核实旧引用，按专用 Service、PG 顺序清尾。仍有组缺口才分配新组和新 Role ID | US-3，或全组只有被隔离的一个 Pod |
| 组仍有成员，目标 Role 实例为空 | 保留组和适用的 PG，释放旧 Role 实例身份。按该角色最新数量缺口分配新 Role ID | US-2，或 US-1 恰好清空 Role |
| 同一 Role 实例仍有受管成员 | 保留完整组 ID、Role ID、幸存 UID 和已应用布局，仅补缺失 rank | US-1，Entry 或 Worker 单独退出 |
| 已缩容或其他实例已满足要求 | 不额外补建，不按原清单逐个创建 | 三个 US 均适用 |

整实例脱管不走同进程受控换员特例。控制器重启后不会从旧现场、残余 PG 或 Service 推导出一个应当复活的空实例。若原 Pod 已被外部删除且没有脱管证据，不能再推断用户意图，按普通故障处理并由上层报告现场缺失。

## 4. Pod Hash 随机命名与重复成员收敛

### 4.1 两种身份

- 逻辑成员键 `K = (MS UID, group-instance-id, roleName, role-instance-id, rank)`。命名空间由 MS 确定。使用完整受保护标签，Entry 为 0，Worker 从 1 开始。
- 物理对象由 namespace、实际 name 和 UID 确定。禁止把旧 UID 的删除、摘流或更新意图套用到新 UID。版本和模板用于校验当前操作，不进入 K。升级不能绕过原有成员另造一个同 rank 的名字。

### 4.2 创建和重试

[ensureMembers](https://github.com/VanderChen/kthena/blob/1e8a1a24bc91c7ef2f39859c1ee17b95f4f6cf96/pkg/model-serving-controller/controller/hash_write.go#L449-L516) 先按应用中的历史版本构造缺失成员，设置身份标签，再执行插件链。拟在这个位置接入以下逻辑。

1. 每次遍历 rank 都清空 `HookRequest.RetryPodName`。若当前是待重试的 Create，核对完整 K、Revision 和模板摘要，只处理匹配的 rank，并传入回执原名。
2. `pod-hash` 在 Headless Service 插件之前运行。有重试名时原样使用，否则随机生成后缀，超长时缩短基础名。Service 名沿用 Role 实例的 Entry 基名。插件执行后验证最终名称与身份，快照和驱逐校验复用相同规则。
3. [beginPodWrite / endPodWrite](https://github.com/VanderChen/kthena/blob/1e8a1a24bc91c7ef2f39859c1ee17b95f4f6cf96/pkg/model-serving-controller/controller/hash_receipts.go#L115-L170) 记录最终名称。明确拒绝首次请求后刷新观察结果。同名冲突需核实实际对象，不能接管或删除未知对象。结果未知时保留 `writeDoubt`，仅在原操作仍获准时重试原名。重试收到 409 不能证明首次请求失败。
4. 如果实时快照已证实另一个有效 UID 满足同一 K，停止重发旧 Create。解除该请求对补建的占位，保留尚需核实的历史引用，避免 `reconcileDoubts` 长期阻塞该 ServingGroup。旧请求若迟到，按下节重新处理。重启后仅从实际对象恢复，不另建持久化名称表。

### 4.3 快照和清理决策

当前 [observe](https://github.com/VanderChen/kthena/blob/1e8a1a24bc91c7ef2f39859c1ee17b95f4f6cf96/pkg/model-serving-controller/controller/hash_snapshot.go#L266-L353) 遇到相同 rank 会返回 `conflicting member`。仅为启用命名插件的 Hash 负载新增以下处理。原有的 Role 身份冲突和非法标签校验继续生效。

| 位置 | 拟议改动 |
| --- | --- |
| `observe` | 先校验归属并按 K 分桶，再选成员。完整物理集合保留全部受管 UID、版本和终止中的对象，供删除复核、历史引用、Service、PodGroup 和代表标签处理。脱管对象不入桶 |
| `hashReplica` | `ranks[rank]` 只放保留成员，`duplicates[rank]` 记录额外对象。先排除删除中或已承诺退出的成员，再按创建时间和 UID 升序选择。全部终止时等待消失，不能提前补建 |
| `evaluateReplica` | 重复期间不计 Ready，不允许版本晋升或把额外成员的 Failed 当作整个 Role 故障。实际 UID 仍占用物理资源。其他实例按原预算继续调谐 |
| `collectCandidates` | 对身份、版本、模板一致的多余 UID 提出 `cleanupDuplicate`，纳入现有 Resume 批次。先续办已提交的整实例退出。隔离暂停范围内不新发删除。原地更新、驱逐预约或写回执冲突时先核实原操作，不能互相等待 |
| `recheckPlan / execute` | 复用 [verifyDisruption](https://github.com/VanderChen/kthena/blob/1e8a1a24bc91c7ef2f39859c1ee17b95f4f6cf96/pkg/model-serving-controller/controller/hash_write.go#L196-L229) 对照实时受管 UID、资源版本和驱逐预约。复核保留成员仍存活、目标仍为多余成员。变化则放弃本次计划并重算 |

每次删除仅针对一个多余 UID。使用 `writeDelete` 和 UID、resourceVersion 前置条件，不调用会标记整个 Role 或 ServingGroup 的 `retire()`。将新动作接入 `hashReceipt.matches` 和 `reconcileDoubts`，超时后仅在相同目标仍获授权时重试。删除已接受或已显示 Terminating 时等待 UID 消失。不得因为 Ready 顺序反转而改删保留对象。

### 4.4 逐轮验证和并发边界

| 轮次 | 同一个 rank 的受管对象 | 预期行为 |
| --- | --- | --- |
| 1 | 先创建的 A，后创建的 B | 保留 A，复核后删除 B。若另有脱管对象 C，全程忽略 C |
| 2 | A 存在，B 终止中 | 不再补建，不给滚动升级提供可用容量。此时换主也等待 B 消失 |
| 3 | 仅 A | 恢复正常判定。原有 `losses` 逻辑看到该 rank 仍有成员，不因 B 的 UID 消失扩大恢复范围 |

**两个对象不能原子删除或保留。** 删除前若 A 消失，取消本轮对 B 的删除并重新选留。若 A 在复核后被外部删除且 B 也已退出，则按真实缺口重新执行恢复策略。版本不一致或无法证明身份时，保护受影响范围并上报事件。多余对象退出之前可能被调度或进入服务发现，尤其要验证重复 Entry 的地址变化。

**父身份消失。** 旧控制器刚分配新 Role ID，首个 Pod 的创建还在途。换主时没有一个受管 Pod 能证明这个 ID，新控制器可能分配另一个 ID。两个 K 已不同。按 [028 未决写规则](https://github.com/VanderChen/kthena/blob/505f9a865627424f78a31e3b8eeebad9353c271d/docs/proposal/modelserving-deployment/lifecycle.md#L95-L96)，新旧实例都出现后停止新增，按真实超量、依赖和预算收敛。这与同 K 重复的处理不同，不能把两套完整实例误判为两个同 rank Pod。

**保证范围。** 在创建停止、合法成员版本一致、观察最终同步且删除成功的条件下，每个仍需要的 rank 最终只保留一个受管成员。该机制不提供跨对象的原子互斥。

## 5. 改名及脱管的影响

### 5.1 服务身份与伸缩采样

**Headless Service 的生命周期跟随完整 Role 实例身份。** 按 [028 PLG-03](https://github.com/VanderChen/kthena/blob/505f9a865627424f78a31e3b8eeebad9353c271d/docs/proposal/modelserving-deployment/contract.md#L104) 分离 Entry 和全成员服务。两个选择器保留原身份条件，并共同要求 `modelserving.volcano.sh/name=<MS 名称>`。复用受管 Pod 现有标签，脱管时移除。创建及同步时均要核验 Service 的实际 selector，旧选择器缺该条件时仅修复已验证归属的 Service，不能只判断资源已存在。实例身份标签继续用于核实历史现场。单成员换名不能触发 OnRoleDelete。保留原服务名、UID、subdomain 和 ENTRY_ADDRESS，无需修改存活 Pod 或增加身份记录。若 Service 被外部删除，重建不能保留原 UID。

**HPA 按组切换代表。** [本地 Index 选择器](../../pkg/model-serving-controller/controller/model_serving_controller.go#L3196) 仍按首 Role 的 0 号 Entry 匹配。Hash 路径才使用下表的代表标签。脱管后重查旧 UID 已不匹配，从该组仍受管、未退出且不在待脱管范围的 Entry 中重选，按 028 顺序处理。无候选时等新成员，避免在整组分批脱管时反复选举。换主后按实物重算，不对旧 Pod 补回标签。

| 影响面 | 必须改动或验证的行为 |
| --- | --- |
| 启动参数 | 原名末段由 rank 变成后缀。用显式 rank 或 [WORKER_INDEX](../../pkg/model-serving-controller/utils/utils.go#L175) 获取成员编号。node-rank 是引擎在一次多节点运行中的节点编号，仅在一 Pod 一节点且布局一致时可直接映射。组和 Role 的随机 ID 不能当整数编号 |
| Entry、Worker DNS | [原插件](../../pkg/model-serving-controller/plugins/headless_service_plugin.go#L60) 让 hostname 跟随 Pod 名，ENTRY_ADDRESS 由 Entry 基名生成。拆开 Pod 名与服务名。服务名跟随 Role 身份，不带 Pod 后缀。单 Pod 替换后原 Pod FQDN 可能仍可解析。验证 [DNS](https://kubernetes.io/docs/concepts/services-networking/dns-pod-service/)、端点、缓存过期和新旧地址切换 |
| 服务发现 | 只移除两个字段不会改变标签选择结果。Kthena 内部按受管索引发布真实名字。由两个 Service 的共同标签排除旧地址，验证 EndpointSlice 与 DNS 最终收敛 |
| RankTable 与发现 | 按组、Role、rank 生成唯一记录，写入当前 UID 对应的真实 IP。脱管 UID 不得继续出现在受管成员表。引擎重连及推理结果不纳入 Kthena 验收 |
| HPA、KEDA、内置伸缩 | [028 的 scale-owner](https://github.com/VanderChen/kthena/blob/505f9a865627424f78a31e3b8eeebad9353c271d/docs/proposal/modelserving-deployment/identity.md#L99-L106) 与 MS 名、entry 共同构成 /scale 选择器。移除 scale-owner 即可排除该代表。外部指标需按数据源验证。[内置 PodSource](../../pkg/autoscaler/util/client.go#L92) 未使用此键，应在[就绪及失败判断](../../pkg/autoscaler/autoscaler/metric_collector.go#L242)前按当前 MS 的控制引用及 UID 过滤 |
| Volcano | `scheduling.k8s.io/group-name` 关联 PodGroup，`volcano.sh/task-spec` 表明组内任务。仅去掉前者，后者不单独建立原组引用。验证调度器缓存移除旧成员、补位成员使用正确 PG 和 task、资源及 gang 条件满足 |
| 清理、审计、升级 | 仅按真实控制引用和 UID 清理。告警、日志关联完整 K 与 UID。名称可复用。旧版不支持随机后缀时禁止直接降级。存量 Index 和未启用后缀的 Hash 均不原地改名 |

上述发现与伸缩约束也适用于整 Role、整组隔离。它们由脱管后仍可被选中引起，换新 Role ID 只能避免按旧 Role 精确寻址，无法修正宽泛的标签选择器。

### 5.2 Volcano 源码推演

**适用范围。** 本地 Kthena 基线为 `fe47924a`。[go.mod](../../go.mod) 引入的是 Volcano API 包并有 replace，不能由此推断线上 scheduler 或 controllers 镜像。以下使用本地 [Volcano 41f27d5](https://github.com/volcano-sh/volcano/blob/41f27d567fb5bdaf2cab01e1caaf48f7e266eefb/pkg/scheduler/cache/event_handlers.go) 的调度器和普通 PodGroup 控制器。另核对 v1.14.0 的 [Job 归属](https://github.com/volcano-sh/volcano/blob/v1.14.0/pkg/scheduler/api/job_info.go#L144-L162) 和 [Gang 就绪判定](https://github.com/volcano-sh/volcano/blob/v1.14.0/pkg/scheduler/plugins/gang/gang.go#L167)。以下结论适用于相应插件已启用的路径，未假定生产部署版本。

#### 原 Pod 如何退出旧组

1. **建组。** [Kthena PG 管理器](../../pkg/model-serving-controller/podgroupmanager/manager.go#L246-L325) 在有 PG CRD 且调度器为 volcano 时为组创建 PG。PG 受 MS 控制。[最低成员数](../../pkg/model-serving-controller/podgroupmanager/manager.go#L357-L389) 按每种角色的最低实例数乘以 `1 + workerReplicas` 求和，未配最低实例数时取期望数。`minResources` 聚合对应请求。暂停不修改这些值。
2. **标识。** [Pod 注解](../../pkg/model-serving-controller/podgroupmanager/manager.go#L563-L574) 中 `scheduling.k8s.io/group-name` 定位 PG，`volcano.sh/task-spec` 描述任务。[子组策略](../../pkg/model-serving-controller/podgroupmanager/manager.go#L790-L802) 先匹配 MS name 和 role，再按 role-id 划分子组。子组大小与最低子组数分别约束实例内成员数和角色实例数。
3. **更新。** [调度器监听 Pod Update](https://github.com/volcano-sh/volcano/blob/41f27d567fb5bdaf2cab01e1caaf48f7e266eefb/pkg/scheduler/cache/cache.go#L781-L811)。[updatePod](https://github.com/volcano-sh/volcano/blob/41f27d567fb5bdaf2cab01e1caaf48f7e266eefb/pkg/scheduler/cache/event_handlers.go#L362-L395) 对已有 nodeName 的运行中 Pod 先删旧缓存，再用新对象加回。这里的 deletePod 操作缓存，不向 API Server 删除 Pod。[DeleteTaskInfo](https://github.com/volcano-sh/volcano/blob/41f27d567fb5bdaf2cab01e1caaf48f7e266eefb/pkg/scheduler/api/job_info.go#L788-L799) 移除旧 UID 的资源请求、分配量、任务索引和子组关系。已在缓存分配但 API 尚无 nodeName 的短窗存在跳过更新的分支，不能把 Pending 或绑定中的 Pod 套用为已运行案例。
4. **重新归属。** [getJobID 和 getTaskRole](https://github.com/volcano-sh/volcano/blob/41f27d567fb5bdaf2cab01e1caaf48f7e266eefb/pkg/scheduler/api/job_info.go#L180-L204) 分开取值。前者只按 namespace 和原 PG 注解生成 JobID，后者读 task-spec。去掉原 PG 注解后 JobID 为空。[getOrCreateJob](https://github.com/volcano-sh/volcano/blob/41f27d567fb5bdaf2cab01e1caaf48f7e266eefb/pkg/scheduler/cache/event_handlers.go#L72-L88) 不将其加入原 Job。[addTask](https://github.com/volcano-sh/volcano/blob/41f27d567fb5bdaf2cab01e1caaf48f7e266eefb/pkg/scheduler/cache/event_handlers.go#L230-L253) 仍把有节点、未终止的 Pod 计入节点。updatePod 在新对象缺 controller 时会在处理对象上沿用旧 owner，这段代码没有写回 API，也不能据此重建 JobID。
5. **两个反例。** 只删 name 会使旧 Pod 不再匹配原子组条件，却仍有旧 JobID，不能保证移出整组计数。只删 task-spec 也不改变 JobID。故脱管时移除原 PG 注解，保留 task-spec。若安装还设置了 `scheduling.volcano.sh/group-name`，需排查[部分 vGPU 放置逻辑的回退键](https://github.com/volcano-sh/volcano/blob/41f27d567fb5bdaf2cab01e1caaf48f7e266eefb/pkg/scheduler/api/devices/nvidia/vgpu/utils.go#L171-L187)，不可将它和调度器核心的 JobID 规则混同。

#### 一个 Worker 补位时 Gang 是否会卡住

假定只有一个 Decode 实例，Entry 加三个 Worker，各一张 GPU。启用子组和 gang，minMember=4、subGroupSize=4、minSubGroups=1，其他条件均满足。下表只统计此例的非 BestEffort 成员。

| 观察时刻 | 原 Job 有效任务 | 调度器已就位任务 | 原组满足最低条件 | 此例的物理资源 |
| --- | ---: | ---: | --- | --- |
| 脱管前 | 4 | 4 | 是 | 4 张 GPU |
| 缓存处理旧 Worker 脱管后 | 3 | 3 | 否 | 仍占 4 张 |
| 同 role-id 的新 Worker 已 Pending | 4 | 3 | 任务数量可达标，尚不能提交分配 | 仍占 4 张 |
| 新 Worker 在调度会话中获分配 | 4 | 4 | 子组及整组可同时达标 | 需有第 5 张，成功绑定后共占 5 张 |

[ValidTaskNum](https://github.com/volcano-sh/volcano/blob/41f27d567fb5bdaf2cab01e1caaf48f7e266eefb/pkg/scheduler/api/job_info.go#L1242-L1269) 计 Pending。[ReadyTaskNum](https://github.com/volcano-sh/volcano/blob/41f27d567fb5bdaf2cab01e1caaf48f7e266eefb/pkg/scheduler/api/job_info.go#L989-L1000) 和[子组同名计数](https://github.com/volcano-sh/volcano/blob/41f27d567fb5bdaf2cab01e1caaf48f7e266eefb/pkg/scheduler/api/sub_job_info.go#L239-L258) 会计入 Running、Allocated 等状态，和 Kubernetes 的 Ready 探针含义不同。[Gang](https://github.com/volcano-sh/volcano/blob/41f27d567fb5bdaf2cab01e1caaf48f7e266eefb/pkg/scheduler/plugins/gang/gang.go#L57-L95) 先看有效性，[提交前](https://github.com/volcano-sh/volcano/blob/41f27d567fb5bdaf2cab01e1caaf48f7e266eefb/pkg/scheduler/plugins/gang/gang.go#L191-L205) 再看任务、子组及整组是否达标。[allocate](https://github.com/volcano-sh/volcano/blob/41f27d567fb5bdaf2cab01e1caaf48f7e266eefb/pkg/scheduler/actions/allocate/allocate.go#L380-L422) 可在分配后检查 JobReady 并提交。因此已有的三个运行成员继续计数，无需重新等待四个新 Pod 一起入队。若节点、队列、拓扑、亲和性或其他子组不满足条件，补位仍可等待。不能通过降低 minMember 或删除原 PG 掩盖这个缺口。

- **Role 级。** 父组仍在时复用原 PG，新 Role 用新 role-id 组成新子组。若要求每实例四成员，旧实例的脱管成员不能与新实例凑数。新实例需要按完整门槛创建，不能等首个新 Pod Ready 再提交其余必需成员。
- **组级。** 原组完全退出时核查引用，再按旧 PG UID 清尾。新组使用新 PG。PG 统计、缓存和节点实占是三种不同事实，不能根据原组任务为零推断 GPU 已回收。
- **旧现场可能出现新 PG。** [普通 PG 控制器](https://github.com/volcano-sh/volcano/blob/41f27d567fb5bdaf2cab01e1caaf48f7e266eefb/pkg/controllers/podgroup/pg_controller.go#L92-L100) 对 Pod 注册 Add。单次 Update 通常不触发其创建逻辑。启动重新列举或已有待处理 Add 时，[检查调度器名和现有注解](https://github.com/volcano-sh/volcano/blob/41f27d567fb5bdaf2cab01e1caaf48f7e266eefb/pkg/controllers/podgroup/pg_controller.go#L152-L182) 后可为无组 Pod [创建普通 PG 并回填](https://github.com/volcano-sh/volcano/blob/41f27d567fb5bdaf2cab01e1caaf48f7e266eefb/pkg/controllers/podgroup/pg_controller_handler.go#L293-L321)。没有控制型 owner 时，[组名](https://github.com/volcano-sh/volcano/blob/41f27d567fb5bdaf2cab01e1caaf48f7e266eefb/staging/src/volcano.sh/apis/pkg/apis/helpers/helpers.go#L193-L207) 使用 Pod UID，[PG 所有者](https://github.com/volcano-sh/volcano/blob/41f27d567fb5bdaf2cab01e1caaf48f7e266eefb/pkg/controllers/podgroup/pg_controller_handler.go#L496-L514) 为 Pod。验收和重试只检查与原 PG 的关联，不反复清空合法的新组。不能宣称彻底退出 Volcano 或不占任何队列配额。

### 5.3 删除 name 对现有路径的影响

下面的 name 指 `modelserving.volcano.sh/name`，和 `metadata.name`、`modelserving.volcano.sh/group-name`、`scheduling.k8s.io/group-name` 是四个不同字段。**启用 Headless Service 时移除 name，否则保留。两条路径都按控制引用和 UID 判断是否受管。** 仅删 name 无法解除所有权、退出原 PG 或清除已有的发现配置。

#### 同一个 Pod 的更新为什么走删除回调

```text
更新前   controller=MS   name=model   group-name=G7    过滤器匹配
更新后   无控制引用      无 name      group-name=G7    过滤器不匹配
共享 Pod 缓存仍有该对象，事件处理器收到 Delete(oldPod)
```

[共享 Informer](../../pkg/model-serving-controller/controller/model_serving_controller.go#L131-L150) 按 group-name 存在过滤，因此对象还在缓存。[第二层事件过滤](../../pkg/model-serving-controller/controller/model_serving_controller.go#L229-L247) 判断 MS owner 或 name 与组标签齐全。[client-go v0.34.2](https://github.com/kubernetes/client-go/blob/v0.34.2/tools/cache/controller.go#L326-L339) 对从匹配变成不匹配的更新调用旧对象的删除回调。若只改 updatePod，就会漏掉这条路。

以 Worker 04 为例。假设 UID 为 u04，更新前后资源版本为 100 和 101，保留组名和 role-id。条件 A 是存在 MS owner，条件 B 是 name 和 group-name 标签均存在且有效。过滤器判断 A 或 B，和后续严格核对 MS UID 的归属校验分开。

| 旧对象匹配 | 新对象匹配 | client-go 调用 | 本例含义 |
| --- | --- | --- | --- |
| 是 | 是 | OnUpdate(old, new) | 未启用 Headless Service，去掉控制引用仍有两个标签，或单独去掉 name 仍有 MS owner |
| 是 | 否 | OnDelete(old) | 启用 Headless Service 时一次移除两项，回调拿到版本 100，仍带旧引用和 name |
| 否 | 是 | OnAdd(new) | 对象重新满足过滤条件，不代表新建 Pod |
| 否 | 否 | 无回调 | 脱管后改变状态，或被 Volcano 分配独立组 |

注意两个细节。过滤器的 `OnDelete(old)` 只调用本地处理函数，没有向 API Server 发 DELETE。共享缓存已经接收更新，同一名字此时可能读到 101 或更晚的版本。日后真正删除已脱管 Pod 时，删除对象仍不匹配，当前过滤器通常不会再通知该处理器，不能依赖第二次 Delete 解除暂停或确认清理。

现有 [deletePod](../../pkg/model-serving-controller/controller/model_serving_controller.go#L450-L470) 用旧对象找到 MS。[stalePodDeletion](../../pkg/model-serving-controller/controller/instance_lifecycle.go#L101-L120) 对正常 API 对象直查同名 Pod，只要仍存在就按过时删除回调处理并让 MS 重新入队。因此这次事件本身通常不会进入 [handleDeletedPod](../../pkg/model-serving-controller/controller/model_serving_controller.go#L2427)。但这只避免误触发删除，不能保证 Store 自动移除旧 UID。Hash 必须先按旧 MS UID 唤醒根，在快照重新判定归属，直接排除脱管 UID 并刷新插件。错过整个过程时从现存实物恢复。

**建议复用现有过滤器。** Hash 的新增、更新和删除回调都只负责按旧或新对象能证明的 MS UID 入队，分流发生在 Index 的 Store 修改、插件调用和恢复决策之前。删除回调用旧对象确定原根及待核查 UID，不能用它判断当前所有权。无需新增专门的隔离事件或给 Pod 写隔离标记。

| 协调时重查同名 Pod 的结果 | 对旧 UID 的处理 |
| --- | --- |
| 同 UID、控制引用已解除、原组关联已解除 | 排除受管成员，取消未发的该 UID 恢复动作，刷新发现及表。受管成员缺口按暂停范围处理 |
| 同 UID、仍由原 MS 控制 | 不推断物理丢失。若只缺 name，按身份异常处理，不重复创建 |
| 名称相同、UID 已换 | 不继承旧对象的删除或恢复授权。核验新对象归属，再判定当前缺口 |
| NotFound | 原对象已不在，按真实缺失、已有退出承诺及有效暂停重新判定。不能据此报告现场保留成功 |
| 读取失败或身份矛盾 | 不把未知当作缺失，重试或告警 |

暂停有效时不因这一回调删除兄弟 Pod 或提前补位。解除或超时的唤醒来自 MS 事件和本地延迟队列。若脱管时暂停已结束，直接按当前受管集合收敛。未脱管而单独缺 name 的受管 Pod 属身份异常，不能当成合法隔离并再补一份。

| 路径与源码 | 当前行为和风险 | Hash 设计结论 |
| --- | --- | --- |
| [恢复扫描](../../pkg/model-serving-controller/controller/model_serving_controller.go#L2245)、[组状态](../../pkg/model-serving-controller/controller/group_membership.go#L95)、[滚动预算](../../pkg/model-serving-controller/controller/rollout_budget.go#L125) | 用 name 枚举，现场自然退出候选。仅用 name 也会漏掉异常缺标的受管对象 | 按实际 owner 与完整身份交叉检查。Pod 名占用另查，不能将查询不到解释为物理删除 |
| [删除计划](../../pkg/model-serving-controller/controller/pod_deletion.go#L140-L158)、[Role 清理](../../pkg/model-serving-controller/controller/model_serving_controller.go#L2807) | 按组或 Role 列举仍可能看见旧成员，已有 owner UID 检查。旧 DELETE 仅带 UID，同一 UID 脱管不会使 UID 失效 | 保留实时归属检查。沿用 UID 删除前置条件。归属检查后到 DELETE 生效前仍存在竞争，已提交的删除无法撤销 |
| [驱逐校验](../../pkg/model-serving-controller/webhook/eviction_handler.go#L165-L197) | 无 name 直接放行，即使保留 name 也会放行非当前 owner。缓存未刷新时可能短暂使用旧视图 | 脱管后不再享有 MS 驱逐保护。可用预算不能继续计算该 UID，不承诺阻止节点排空 |
| [历史清理](../../pkg/model-serving-controller/utils/controller_revision.go#L199-L260)、[状态引用](../../pkg/model-serving-controller/controller/model_serving_controller.go#L3065-L3077) | 实时保留集合按 name 和受控关系计算，另保留当前、目标及组和 Role 的引用。旧现场本身不锁定历史 | 原版本只由旧 Pod 引用时可能按历史上限回收。排障依赖模板时提前导出，不把现场强行计回受管池 |
| [Pod Discovery](../../pkg/model-serving-controller/plugins/pod_discovery.go#L111-L157) | 只按 group-name 查询，Running 且有 IP 就能写入 ConfigMap。[删除和 RoleSync 回调](../../pkg/model-serving-controller/plugins/pod_discovery.go#L68-L71) 为空。仅删 name 无效，等新 Pod Ready 才刷新也可能再次写入旧 IP | 受管集合变化立即触发刷新，按 name、owner UID、组身份过滤，结果为空也清掉旧地址，不等补位 Ready |
| [RankTable](../../pkg/model-serving-controller/plugins/ranktableutil/sync.go#L273-L309) | name 加组标签及 owner 已排除现场，但[完整性判断](../../pkg/model-serving-controller/plugins/ranktableutil/sync.go#L343-L399) 用拼出的 Pod 名找 Entry 和各成员 | 由快照变更触发刷新。以显式 rank 和真实 UID 定位，缺员时更新为未完成，不能继续发布旧表 |
| [原生 HPA](../../pkg/model-serving-controller/controller/model_serving_controller.go#L3196)、[内置采样](../../pkg/autoscaler/util/client.go#L92) | 两者均有 name。移除 name 已排除旧样本，028 还要释放 scale-owner。仅删 scale-owner 对内置采样无效 | 同一 Patch 移除旧代表标签，内置采样在 Ready 和 Failed 判断前按控制引用和当前 MS UID 过滤，即使 name 保留也排除已脱管成员。外部指标有独立采集范围 |

#### Pod Discovery 和 RankTable 受哪些粒度影响

判断依据是补位后是否继续使用同一份配置。下表按实际补建层级分类，假设插件已启用。单个 Pod 脱管恰好清空 Role 或整组时，按后两行判断。

| 实际变化 | Pod Discovery 按组汇总 | Role 级 RankTable | Group 级 RankTable |
| --- | --- | --- | --- |
| 在原 Role 内补同一 rank | 原组仍在，过滤旧 IP、加入新 IP | 同一份表改成员 UID、IP，显式 rank 不变 | 原组表更新相应成员 |
| Role 全部退出，其他 Role 保留 | 原组仍在，旧 Role 的 Running Pod 仍可能入表，必须过滤 | 清旧实例表，新实例建新表 | 原表继续使用，移除旧实例全部成员再纳入新实例 |
| 整组退出并换 ID | 新组按新组名建表，旧组单独清尾 | 新旧实例的表分开 | 组 ID 不同，不复用旧表 |

[Pod Discovery](../../pkg/model-serving-controller/plugins/pod_discovery.go#L111-L157) 用组名命名 ConfigMap、按组标签选 Pod，最终按 role 名汇总。例：同组 Prefill 不动，Decode 从 r1 换到 r2。旧 r1 的 Running Pod 和新 r2 的 Pod 都带原组名与 decode 标签，重新生成配置时可能把两代 IP 写在同一角色下。旧组全部退出时，[组删除回调](../../pkg/model-serving-controller/plugins/pod_discovery.go#L68-L71) 为空，应由 Hash 专用资源清尾核实旧 ConfigMap，避免残留至 MS 删除。

[ranktable 插件](../../pkg/model-serving-controller/plugins/ranktable/plugin.go#L96-L109) 和 [pod-ranktable 插件](../../pkg/model-serving-controller/plugins/pod-ranktable/plugin.go#L96-L109) 已经有删除、同步入口。前者的 [Role 退出处理](../../pkg/model-serving-controller/plugins/ranktable/plugin.go#L161-L190) 区分删 Role 表与更新组表。后者也有[对应处理](../../pkg/model-serving-controller/plugins/pod-ranktable/plugin.go#L166-L199)。可以复用其生命周期语义，确保 Hash 成员变化能触发这些动作，尤其是 stalePodDeletion 提前返回时不能依赖 OnPodDelete。完整性依赖固定 Pod 名的问题由后缀模式引入，首次创建带后缀的 Pod 就需要适配，无需等到发生隔离。

### 5.4 用现有字段定位现场

沿用[评审稿 4.6](./modelserving-isolation-protocol.zh-CN.md) 的候选查询。原 Pod 只移除关联字段，不写入额外标签或注解。

1. 上层服务取当前任务的原 Pod 清单，用 namespace、Pod 名逐个 GET，校验原 UID。检查无控制型 owner、启用 Headless Service 时无 MS name、无原 PG 关联、无原 scale-owner。允许有不相关的普通引用和独立 PG。若仍受原 MS 管理，仅当原暂停有效且目标一致时续做。
2. 完整隔离后按原 Pod 名、原 group-name 与 role-id、或原 group-name 分别查询三种现场，无需统一过滤 owner。部分脱管时另查控制引用。异常无主 Pod 和历次保留的同 rank 成员都可能命中。无原清单时只能列举候选，不能可靠区分操作批次、原 MS UID 和无关孤儿。Controller 按第 4 节的归属和完整身份识别受管成员，不依赖上层任务记录。
3. 清理前核实补位结果、原 UID 和当前归属，使用 UID 前置条件逐个删除。新 UID、其他 owner、冲突或读取失败时停止操作。404 只证明当前不存在，不能证明隔离曾经成功。

## 6. 上层服务联调时的条件写入

联调协议见[联合评审稿第 4.3 节](./modelserving-isolation-protocol.zh-CN.md)。以下为 JSON Patch 示例。原控制引用下标由实时 GET 确定。原组名缺失时省略对应两行。若 Pod 无 annotations，无需创建该字典。下例为已启用 Headless Service 且带有代表标签的 Entry。未启用时省略 MS name 标签的 test 和 remove。若无该标签，省略 scale-owner 的 test 和 remove。移除 name 前必须确认它等于当前 MS 名称（例中为 model），scale-owner 若存在必须等于当前 MS UID。发现冲突时停止并核查。出现版本冲突应重读原 UID 后再判断是否需要重试。

### 写入暂停请求

此例指定 180 秒，省略时取 120 秒。下文解除示例使用响应中实际保存的完整字符串，不能自行重组 JSON。实时读取 MS，确认暂停键不存在。以 UID 和资源版本为前提，防止并发覆盖。若 annotations 尚不存在，改为一次添加包含该键的 annotations 对象。以下 ID 均为缩写。

```json
[
  {"op":"test","path":"/metadata/uid","value":"ms-81"},
  {"op":"test","path":"/metadata/resourceVersion","value":"8101"},
  {"op":"add","path":"/metadata/annotations/workload.kthena.io~1fault-isolation","value":"{\"scope\":\"Role\",\"name\":\"model-x7k2p/decode-h4q9m\",\"timeoutSeconds\":180}"}
]
```

批量 Pod 请求只需将上例的注解值替换为评审稿第 4.3 节的 `scope=Pod` 和 `names` 示例。每次 Pod Patch 前核对同一笔注解原值及整批剩余时间，不能为下一个 Pod 续期。全部成功后只清一次键。若到期仅部分成功，停止发起新 Patch，核实已提交对象的 UID 和控制引用，按实际结果逐个记录并由控制器统一解除。

### 逐个修改原 Pod

```json
[
  {"op":"test","path":"/metadata/uid","value":"pod-entry"},
  {"op":"test","path":"/metadata/resourceVersion","value":"8102"},
  {"op":"test","path":"/metadata/ownerReferences/0/uid","value":"ms-81"},
  {"op":"test","path":"/metadata/ownerReferences/0/controller","value":true},
  {"op":"test","path":"/metadata/annotations/scheduling.k8s.io~1group-name","value":"model-x7k2p"},
  {"op":"test","path":"/metadata/labels/modelserving.volcano.sh~1name","value":"model"},
  {"op":"test","path":"/metadata/labels/modelserving.volcano.sh~1scale-owner","value":"ms-81"},
  {"op":"remove","path":"/metadata/labels/modelserving.volcano.sh~1name"},
  {"op":"remove","path":"/metadata/labels/modelserving.volcano.sh~1scale-owner"},
  {"op":"remove","path":"/metadata/annotations/scheduling.k8s.io~1group-name"},
  {"op":"remove","path":"/metadata/ownerReferences/0"}
]
```

### 按 MS UID、资源版本和注解原值解除暂停

上层服务正常解除和 Kthena 超时清理共用以下 Patch。清理前重新读取 MS，示例中最新资源版本为 `8103`。三个 test 与 remove 在同一请求内提交。该版本校验仅针对 MS 注解写入，不改变普通 Pod 删除逻辑。

**相同请求的边界。** 资源版本能拒绝基于旧快照发出的迟到 Patch。若注解已被删除后又写入完全相同的值，而控制器漏掉中间的删除事件，单凭当前对象无法区分两次请求，可能沿用旧计时或提前清理。结果不明时上层应停止旧任务重试并核实，不能用新读到的版本继续执行旧任务。

```json
[
  {"op":"test","path":"/metadata/uid","value":"ms-81"},
  {"op":"test","path":"/metadata/resourceVersion","value":"8103"},
  {"op":"test","path":"/metadata/annotations/workload.kthena.io~1fault-isolation","value":"{\"scope\":\"Role\",\"name\":\"model-x7k2p/decode-h4q9m\",\"timeoutSeconds\":180}"},
  {"op":"remove","path":"/metadata/annotations/workload.kthena.io~1fault-isolation"}
]
```

## 7. 验证范围

批量场景在同一笔请求中组合三类缺口，分别为同一 Role 的一个目标 rank、同池清空的两个 Role、另一整个 ServingGroup。核对暂停的 rank 集合、两个独立副本池的 D 值分别为 2 和 1。换主前后重复计算，验证不会按 Pod 数重复扣减。再加入同一 Role 的非目标缺员，验证可以独立补齐。覆盖最后一次 Patch 超时、实际已生效但响应丢失和整笔注解被快速清除。

单元测试覆盖随机命名、同进程按原名重试、不同 rank 的重试信息隔离、创建时间相同的 UID 排序、三份重复成员、Ready 翻转、删除前保留对象消失、版本冲突及已脱管对象排除。

集成测试需在 API Server 写入前后分别阻塞请求并切换 Leader。核对真实创建请求名、Pod UID、暂停期间的写入记录、EndpointSlice、伸缩样本和受管成员表。再分别注入错过整个暂停、旧现场被移除、整 Role 首次创建迟到及启动后重放旧事件，验证两类超量采用第 4.4 节的不同处理方式。

对缺省、Index、普通 Hash、启用插件的 Hash分别验证准入、控制器分流、命名、恢复、升级及状态发布。验证普通 Hash 拒绝单个和批量 Pod 隔离，启用插件后的 Role 和组级行为与 Hash 一致。

用可控时钟测试 179 秒、恰好 180 秒、延迟观察、提前唤醒和换主重新计时。注解单独增删也要入队。模拟清理返回 403、超时已成功、读失败、同名 MS 重建和新请求抢先写入，检查恢复不依赖清键成功，旧快照的清理被拒绝，同值重发且漏掉删除事件时验证第 6 节的限制，正常完成无需 Kthena 写暂停键。

## 附录 Hash 状态机与逐轮调谐示例

### 实例和写请求如何转换状态

同一个 Pod 消失，可能是尚未建齐、真实故障、正常退出或上层主动脱管。控制器先判定实例处于什么状态，再决定能否恢复。

| 本轮观察 | ServingGroup 或 Role 实例的状态与处理 |
| --- | --- |
| 刚分配身份，首个 Pod 还没出现 | `Reserve` 已占一份创建名额，后续观察到部分成员时进入 `Build`，只补缺失成员 |
| 成员已齐 | `Unready` 等待就绪。必要成员全部就绪且无影响服务的未决操作时进入 `Ready` |
| 确认成员意外丢失或故障达到恢复条件 | `Lost` 提交恢复候选。仅发现缺员但无法证实故障时走 `Build`，避免扩大删除范围 |
| 正在原地更新 | `Patch` 跟踪目标版本、原 UID 和容器状态。未决写先核实，确认故障后才按策略修复 |
| 部分成员已有合法删除标记 | `Marked` 只续办已标记的原 UID，不能据此删除其他成员 |
| 已确认整个实例退出 | `Drain` 等待原成员退出，`Cleanup` 清理无引用的专用资源，`Gone` 结束旧身份。迟到的 Ready 事件不能再激活它 |
| 身份、历史或操作证据冲突 | `Guard` 暂停相关范围的写入并重读。退出中的实例进入 `SealGuard`，保留已确认的退出决定 |

每次写请求也要核实结果。API 返回成功表示请求已受理（`Accepted`），需要观察到预期效果才记为 `Applied`。超时或断连进入 `Doubt`，重读核实后再重试。不能因暂时没看到 Pod 就另分配一个身份。

**对外状态与本轮动作分开计算。** 仍有版本工作时报告 `UpdateInProgress`，即使本轮正在扩容。没有版本工作、仍需初建、扩缩或修复时报告 `Progressing`。当前目标已满足且相关操作已结束时报告 `Available`，包括灰度配比已达或显式缩零。隔离沿用这套状态，不增加新的主状态。

### 逐轮推演：一次扩容、缩容、滚动升级和故障恢复

以下用同一个 ModelServing 连续演示四次操作。初始只有一个 ServingGroup，Prefill 保持不变，Decode 有两个已就绪的 A 版实例 `a`、`b`。每个实例包含一个 Entry 和一个 Worker。小写字母是实例 ID 的简写，A、B 是模板版本。采用 `RoleRollingUpdate`，按实例重建，恢复策略为 `None`。

**每行是一次独立的 Reconcile。** 表中省略共同的起点 `Observe`。每轮先核实上轮结果，再选择一个分支。表中假设没有其他并发变更，普通创建或删除能在一批内提交，除特别列出的情况外，前置资源已齐备。实际执行时，事件合并可能跳过某些等待轮次，分批写入或重试也可能增加轮次。

#### 场景一 · Decode 从 2 个扩到 3 个

用户只修改副本数，模板仍是 A。控制器需要区分“还差一个实例”和“第三个实例已经创建，但尚未 Ready”。

| 轮次与触发事件 | 本轮观察 | 根状态机选择与执行结果 |
| --- | --- | --- |
| 1 · 副本数改为 3 | 期望 3 个，实际只有 `a、b`，没有在途创建 | `Scale`。分配新 ID `c`，登记创建名额，提交 A 版 Entry 和 Worker 的创建请求 |
| 2 · 收到新 Pod 事件 | `c` 的两个 Pod 已存在但还未全部 Ready。实际 3 个，可用 2 个 | `Wait`。数量已满足，不创建第 4 个实例，等待就绪事件 |
| 3 · 最后一个 Pod Ready | `a、b、c` 均就绪，版本一致，没有未完成操作 | `Full`。本轮无需创建或删除，确认扩容完成 |

这里同时出现两种状态变化。实例 `c` 从预约创建（`Reserve`）到成员齐备但未就绪（`Unready`），再到 `Ready`。整个 ModelServing 的根状态机则依次选择 `Scale → Wait → Full`。若只观察到部分成员，实例还会经过 `Build`。

#### 场景二 · Decode 从 3 个缩回 2 个

接上例，假设控制器按版本、健康和退出成本选中 `c`。本例特意让删除标记和实际删除分两轮完成，展示 `Resume` 的作用。

| 轮次与触发事件 | 本轮观察 | 根状态机选择与执行结果 |
| --- | --- | --- |
| 4 · 副本数改为 2 | 三个实例都在，超过期望 1 个 | `Scale`。选定 `c` 退出，写入删除标记。本批到达写入上限，尚未发送删除请求 |
| 5 · 重新入队 | `c` 的原 Entry 和 Worker 都有合法删除标记，退出范围已确定 | `Resume`。核实原 UID 后续发删除请求，不再从 `a、b` 中选第二个实例 |
| 6 · 收到删除中事件 | `c` 的 Pod 仍处于 Terminating，已经没有待发送的删除请求 | `Wait`。退出中的 Pod 仍占用物理容量。不会因成员陆续消失而触发故障补建 |
| 7 · 删除完成 | `c` 已无成员，相关清理完成，`a、b` 均可用 | `Full`。确认缩容完成 |

第 4 轮决定“退出谁”，第 5 轮只完成已经批准的操作。若两项在同一批内完成，就无需单独经历第 5 轮。

#### 场景三 · 先灰度发布 B，再全量升级

当前有两个 A 版实例 `a、b`。用户发布 B，设置 `partition=1`、`maxSurge=1`、`maxUnavailable=0`。灰度目标是 1 份 A 和 1 份 B。换版期间最多同时占用 3 份容量，主动退出旧实例后至少要有 2 份可用。

| 轮次与触发事件 | 本轮观察 | 根状态机选择与执行结果 |
| --- | --- | --- |
| 8 · 模板改为 B | 还没有 B 的版本记录 | `Bind`。先创建 ControllerRevision，本轮不换 Pod |
| 9 · 版本记录可用 | 实际 2A，目标 1A + 1B。总数已满足，允许多建 1 份 | `Roll`。创建 B 版实例 `u`。这次额外创建用于换版，归入 Roll |
| 10 · 新 Pod 已出现 | `a、b` 可用，`u` 尚未 Ready。3 份容量已占满 | `Wait`。再建会超过容量上限，先删旧实例会使可用数降到 1 |
| 11 · `u` Ready | 3 个实例都可用。B 已够 1 份，A 多 1 份 | `Roll`。批准并提交旧实例 `b` 的退出操作，保留 `a、u` |
| 12 · `b` 退出完成 | `a` 为 A，`u` 为 B，均已就绪且无残留操作 | `Partition`。灰度配比达到要求，当前可用，稳定版仍是 A |
| 13 · 用户将分区改为 0 | 目标变为 2B，实际 1A + 1B，已有 1 份空余容量 | `Roll`。创建第二个 B 版实例 `v`，保留首轮已预热的 `u` |
| 14 · `v` Ready | `a、u、v` 均已就绪。两份 B 已满足目标 | `Roll`。提交最后一个 A 版实例 `a` 的退出操作 |
| 15 · `a` 退出完成 | 只剩 `u、v`，两份 B 都可用，相关操作已结束 | `Full`。确认全量发布成功，稳定版从 A 晋升为 B |

第 1 轮和第 9 轮都创建了一个实例。第 1 轮由期望数量增加触发，属于 `Scale`。第 9 轮由版本配比不满足触发，属于 `Roll`。第 10 轮虽然选择 `Wait`，对外仍为 `UpdateInProgress`，因为版本目标还没有达到。

#### 场景四 · B 版实例的 Worker 意外丢失

全量发布后，`u` 的 Worker 被外部删除，Entry 仍在。Controller 收到了原 UID 的删除事件，确认没有缩容、换版退出或在途补建。恢复策略 `None` 允许补齐缺失成员。

| 轮次与触发事件 | 本轮观察 | 根状态机选择与执行结果 |
| --- | --- | --- |
| 16 · Worker 删除事件 | 实例工作集确认 `u` 缺少 rank 1。Decode 实例仍有 `u、v` 两个，但只有 `v` 完整可用 | `Repair`。按 `u` 已应用的 B 版模板补建 rank 1，保留原 Entry 和实例 ID |
| 17 · 新 Worker 已创建 | 同一 rank 已有新 UID，Pod 尚未 Ready | `Wait`。不重复创建，也不扩大恢复范围 |
| 18 · 新 Worker Ready | 两个实例都完整可用，仍是 2B | `Full`。确认恢复完成，无需切换版本 |

**如果故障发生时还收到扩容请求，哪件事先做？** 假设第 16 轮同时发现期望从 2 增到 3。控制器先把 `u` 的缺员计入可用性损失。若扩容条件满足，本轮选择 `Scale` 新建第 3 个实例。下一轮确认该创建已计入数量，若 `u` 仍缺 Worker 且没有更高优先级动作，再选择 `Repair`。每轮都依据最新观察重新判断，扩容不会抹掉原来的故障。

### 扩缩容、恢复和版本判定

- **扩缩容。** 扩容先补期望数量的净缺口，缩容按版本需要保留的份数选择退出实例。纯扩缩容和同版修复单独计算，不借用滚动升级的额外容量。已脱管的 Pod 不计入受管副本，但继续占用实际资源。
- **协调升级。** 配有跨 Role 协调时，换版要满足启动依赖和进度偏差限制，关联 Role 达标后共同晋升稳定版。净扩容不受换版偏差限制。原地更新期间只暂停正在更新单元内部的子副本调整。
- **恢复与重启。** 重启后只看到 Entry 和 Worker 1，无法仅凭 Worker 2 缺失判断它是尚未建成还是被删除。没有其他故障证据时，按该实例已应用的模板补 Worker 2。确认故障或实际删除后才按恢复策略判断是否扩大重建范围。主动脱管按评审稿第 4.4 节单独处理。
- **版本统计。** 按完整实例判断版本归属，按实际可服务能力判断可用性。Role 滚动期间，同一 ServingGroup 中的 Prefill 和 Decode 可能暂时属于不同版本，该 ServingGroup 可以可用，但不能计为完整的新版或旧版。
