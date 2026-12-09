# ModelServing 主动隔离与自动补位方案

> 客户沟通稿 · 2026-12-09。本文描述拟支持的能力，尚不代表当前版本已经实现。

## 1. 背景与目标

推理实例出现故障时，运维通常需要保留原 Pod，以查看日志、采集诊断信息和分析现场。同时，业务期望 ModelServing 继续维持原有的受管容量，通过新的 Pod 替代故障成员。

直接删除 Pod 会丢失原 Pod 现场；只移除 ownerReference，也不足以让当前实现完成安全脱管和补位：原 Pod 仍占用固定名称，且可能进入现有的孤儿清理或缺失成员恢复流程。

本方案由 **ERS 对目标 Pod 执行脱管，Kthena 自动补齐受管成员**。原 Pod 留给 ERS 排查，替代 Pod 使用新名称，继续归原 ModelServing 管理。ModelServing 的期望副本数不变。

本期覆盖管理关系解除、原 PodGroup 关联解除和自动补位。Headless Service 的适配不在本次方案范围内；本方案也不将脱管等同于业务流量已经摘除。

## 2. 方案示意

示例中，MS `demo` 的 Group `demo-0` 包含 Role 实例 `prefill-0`，该实例需要一个 Entry 和一个 Worker。ERS 隔离 Worker 后，原 Pod 保留，Kthena 新建另一个 Worker 补回同一逻辑位置。

![ERS 对原 Pod 执行脱管 Patch，Kthena 使用新名称补回原逻辑位置](images/pod-isolation/example.png)

[查看原尺寸示意图](images/pod-isolation/example.png)

### 三级隔离的范围

| 级别 | ERS 需要处理的 Pod |
| --- | --- |
| Pod | 指定的一个 Pod |
| Role 实例 | 指定 Group 内，一个 Role ID 对应的 Entry 和全部 Worker |
| ServingGroup 实例 | 指定 Group 内全部 Role 副本的所有 Pod |

Role 实例指 `prefill-0` 这样的单个副本，不是所有同名角色副本。Role、ServingGroup 级隔离由 ERS 展开为固定的 Pod 清单，逐个执行相同 Patch；Kthena 补齐相应缺口。

## 3. ERS 负责什么

### 3.1 固定隔离对象并执行 Patch

ERS 先记录目标 Pod 的名称、UID 及原实例位置，再对每个 Pod 尽量在同一次 Patch 中完成以下修改：

| Pod 字段 | 操作 |
| --- | --- |
| `metadata.ownerReferences` | 仅移除指向目标 ModelServing UID 的引用，保留其他 ownerReference |
| `metadata.annotations["scheduling.k8s.io/group-name"]` | 删除 |
| `metadata.annotations["volcano.sh/task-spec"]` | 删除 |

两个 annotation 分别表示“属于哪个 PodGroup”和“在调度 Job 中属于哪类 Task”。删除 `group-name` 是退出原 PodGroup 的关键；`task-spec` 一并清理。若存在同名的 `volcano.sh/task-spec` label，也需要清理，避免调度器回退读取它。

Patch 应携带 Pod UID 和 resourceVersion 校验。发生冲突时重新读取并确认仍是原 UID，再重试。批量操作重试只处理最初确定的 UID 清单，不能重新查询后将替代 Pod 纳入本次隔离。

ERS 不修改 ModelServing 的期望副本数，也不删除共享 PodGroup。

### 3.2 保留并处理原 Pod

ERS 确认 Patch 成功后，负责故障排查、现场信息采集及原 Pod 的最终清理，同时观察替代 Pod 的创建和就绪情况。

脱管不会停止容器运行，也不会释放 GPU 等资源。Kubelet 等基础组件仍按自身职责处理原 Pod；保留 Pod 不等于冻结其全部运行现场。

## 4. Kthena 负责什么

### 4.1 以当前归属确定受管成员

Pod 不再拥有指向当前 ModelServing UID 的 ownerReference 后，Kthena 将其排除在受管成员之外：

- 不再参与受管数量、Ready、版本进度等统计。
- 不再执行故障恢复、滚动更新、扩缩容清理或插件写入。
- 不作为孤儿删除，也不重新认领。
- 刷新由 Kthena 维护的 discovery、ranktable 等成员数据，排除原 Pod。

Controller 要处理归属变化事件，唤醒原 ModelServing 并撤销缓存中的成员状态；重启后也要根据实际对象归属重建状态，不能仅依赖曾经收到过某次事件。

### 4.2 放开 Pod 固定名称限制

将 **逻辑槽位** 与 **实际 Pod 名称** 分开。逻辑槽位由当前 MS UID、Group、Role ID 和 Pod 序号确定，实际名称允许变化。

| 对象 | 示例名称 | 处理方式 |
| --- | --- | --- |
| 原 Worker | `demo-0-prefill-0-1` | 名称、UID 不变，由 ERS 保留 |
| 替代 Worker | `demo-0-prefill-0-1-a7k9` | 使用新名称、新 UID，归原 MS 管理 |

后缀 `a7k9` 仅用于说明唯一命名方式。两个 Pod 可以同时存在，但只有替代 Pod 计入原槽位的受管容量。

Kthena 的缺失检测、Entry/Worker 识别、Ready 判断和相关插件都需要按逻辑身份工作，不能继续要求实际名称等于固定名称。已有固定名称 Pod 需要兼容识别；新建 Pod 应携带稳定的逻辑序号信息。

创建重试、Controller 重启及再次隔离同一槽位时，均不能重复补位或把旧 Pod 误当作替代对象。实现还需要检查插件生成的 hostname、通信地址与新名称的兼容性。

### 4.3 定向补位并更新状态

对于主动脱管形成的缺口，Kthena 按相应槽位补建，不因普通 `RecoveryPolicy` 扩大为其他受管 Pod 的连带重建。普通 Pod 故障、物理删除仍遵循原有恢复策略。

补位沿用已有模板、版本、partition 和滚动保护规则。部分成员补位应保持所属实例的有效版本与布局，避免隔离操作顺带触发升级。

Kthena 创建替代 Pod 后继续跟踪其状态，让 ERS 能区分：

| 结果 | 含义 |
| --- | --- |
| 原 Pod 已脱管 | ERS 已解除其 MS 归属和原调度组关联 |
| 替代 Pod 已创建 | 新对象已进入原 MS 的管理范围 |
| 替代 Pod 已就绪 | 新对象及所属实例满足相应就绪条件 |

### 4.4 对现有实现的主要调整

| 调整位置 | 需要实现的行为 |
| --- | --- |
| Pod 事件及成员缓存 | 识别归属变化，撤销原成员状态并触发 reconcile |
| 孤儿清理、恢复及删除路径 | 尊重脱管边界，防止继续修改或删除原 Pod |
| Pod 创建及名称冲突处理 | 保留原对象，使用不同名称补回同一槽位 |
| 成员完整性、Ready 和版本判断 | 统一使用逻辑槽位及当前 MS 归属 |
| discovery、ranktable 等插件 | 排除脱管成员，并兼容新的实际名称 |

删除保护还必须覆盖并发情况：脱管不会改变 Pod UID，因此只使用 UID 删除前置条件不足以阻止旧删除请求误伤原 Pod。需要重新确认最新归属，并结合 resourceVersion 等并发校验处理。

## 5. 操作边界

- **逐 Pod 生效。** Kubernetes 不提供跨多个 Pod 的原子 Patch。Role、ServingGroup 隔离可能部分成功，ERS 按原 UID 清单重试，Kthena 可边脱管边补位。
- **补位受当前期望配置约束。** 如果同时发生显式缩容，Kthena 按最新有效期望配置收敛，不额外恢复已经取消的槽位。
- **创建不等于立即就绪。** 原 Pod 仍占用资源，替代 Pod 可能因 GPU 等资源不足而 Pending。
- **已发出的删除不能撤销。** 原 Pod 已进入删除流程时，不能承诺通过脱管保留现场；ERS 应重新判断并报告该目标的结果。
- **不自动接管原 Pod。** 本期由 ERS 完成原对象清理，Kthena 持续管理替代对象。

## 6. 验收要点

1. 三级隔离范围准确，批量重试不包含新补位的 Pod。
2. 原 Pod 脱管后名称、UID 保持不变；后续 Kthena 恢复、扩缩容、滚更及 MS 删除均不再操作它。
3. 期望副本数不变时，Kthena 用不同名称补齐对应槽位，其他受管 Pod 不被连带重建。
4. 原 Pod 不参与 Kthena 的容量、Ready、版本进度和成员发现统计。
5. Controller 重启、延迟事件、创建重试和连续隔离不造成误删、重新认领或重复补位。
6. 无可用 GPU 时，原 Pod 仍保留，替代 Pod 的创建和 Pending 状态可被观察。
