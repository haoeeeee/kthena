# ModelServing 故障隔离与异常恢复

上层服务决定保留哪些故障 Pod，逐个解除它们与 ModelServing 的控制关系。Kthena 暂停目标的故障恢复和补建，解除隔离后按剩余受管成员补齐副本。已脱管 Pod 仍占用资源，由上层服务负责后续清理。

## 使用条件

仅支持 `spec.replicaIdentity: Hash`。一次只允许一笔请求。目标正在删除、扩缩容或滚动升级时不要发起隔离。已经提交的删除无法撤销。

| 隔离范围 | 允许的 recoveryPolicy | 注解值示例 |
| --- | --- | --- |
| Pod，需启用 pod-hash 插件 | None | `{"scope":"Pod","name":"model-g7-decode-r8-0-abcde"}` |
| 批量 Pod，可跨 Role 和 ServingGroup | None，需启用 pod-hash 插件 | `{"scope":"Pod","names":["pod-a","pod-b"]}` |
| Role 实例 | None、RoleRecreate | `{"scope":"Role","name":"model-g7/decode-r8"}` |
| ServingGroup 实例 | None、RoleRecreate、ServingGroupRecreate | `{"scope":"ServingGroup","name":"model-g7"}` |

示例缩短了 Hash。实际使用 Pod 名称或标签中的完整 `modelserving.volcano.sh/group-name`、`modelserving.volcano.sh/role-id`，不要从名称中拆分序号。

## 上层服务的操作顺序

1. 核对 ModelServing UID、目标成员 UID 和控制关系。在 ModelServing 上写入 `workload.kthena.io/fault-isolation`。写入成功后即可开始脱管。请求期间不覆盖注解，不更换目标。
2. 对每个目标 Pod 单独执行一次原子 Patch。校验 UID 和 resourceVersion，移除指向当前 ModelServing 的控制型 OwnerReference、PodGroup 关联注解 `scheduling.k8s.io/group-name` 和用于扩缩容统计的标签 `modelserving.volcano.sh/scale-owner`。若该 Role 启用了 headless-service 插件，同时移除标签 `modelserving.volcano.sh/name`，使旧 Pod 退出 Service 选择范围。保留其他引用及元数据。
3. 确认全部目标处理完毕且没有在途写入，再校验 ModelServing UID 和当前注解值，清除本次注解。Webhook 校验脱管操作的合法性，**不拦截提前清除注解**。Kthena 不自动超时解锁。

若 Role 仍有受管成员，补建缺失 rank 时沿用原 Role Hash。Role 已空且 ServingGroup 仍有成员时分配新 Role Hash。ServingGroup 已空时分配新 ServingGroup Hash 和 Role Hash。

**清除注解后，保留已脱管的 Pod，直到替代实例补建完成。** 一笔请求可能在 Controller 两次观察之间完成。此时 Kthena 通过原 Pod 的 UID 和脱管后的元数据区分主动隔离与普通丢失。如果所有保留现场在 Controller 识别前都已消失，Kthena 可能按普通故障处理，在 `recoveryPolicy: None` 下复用原实例身份。

## Patch 超时或上层服务重启

保留注解，直接从 API Server 读取当前对象。Role 用 group-name 和 role-id 查询，ServingGroup 用 group-name 查询，Pod 按请求中的名称查询。查询时不要依赖可能已移除的 name 标签。区分历史保留现场与本次目标，核对原始 UID，不能确认身份时停止写入并告警。

- 已脱管且相关字段均已清理的 Pod 跳过。仍由原 ModelServing 控制的目标使用最新版本重试。超时不代表写入失败。
- 若 Pod 已进入删除流程，等待删除完成并报告现场损失。若 UID 变化、出现其他控制者或无法确认请求仍有效，停止自动操作。
- 未脱管任何 Pod 且确认无在途操作时可以取消。已经部分脱管时应继续完成同一笔请求。重试耗尽后告警并保留注解，受影响的目标会持续暂停。
- 如果已经提前清除了注解，先重新核对原实例及剩余受管 Pod。原目标仍在且没有新请求时，重新写入原隔离请求并补齐脱管。若原实例已被替换，不得将操作转移到新实例。

普通 Hash 下，若同一 Role 只脱管了 rank 0，rank 1 仍受管，提前清除注解可能使控制器沿用原 Role Hash 补建同名 Pod，持续报 `AlreadyExists`。启用 pod-hash 后虽然能生成不同的 Pod 名称，原 Role 仍可能被复用。

## 兜底恢复业务

适用于已经成功保留部分现场的 Role 或 ServingGroup 隔离。只有上层服务明确接受丢失其余目标 Pod 的现场并具有删除权限时，才执行以下步骤。Kthena 不主动删除这些 Pod。

1. 保留原隔离注解，停止重试并核实在途 Patch 的结果。
2. 重新读取剩余目标，逐一核对原 UID、目标身份以及当前控制者。仅删除仍受原 ModelServing 控制的目标 Pod，使用 UID 和最新 resourceVersion 作为删除前置条件，遇到冲突重新核对。
3. 等待被删除的 UID 真正消失，确认目标中没有剩余受管 Pod，已保留的 Pod 未被删除，再清除原注解。删除请求已受理或出现 deletionTimestamp 均不足以解锁。
4. 若删除受阻，保留注解并告警。不要强删保留现场，也不要依靠重启控制器恢复。

例如一个 Role 有 4 个 Pod，前 2 个已脱管，后 2 个无法脱管。经确认放弃后 2 个现场后，上层服务删除后 2 个 Pod，等待它们消失再解锁。Kthena 为替代 Role 分配新的 Hash，前 2 个 Pod 原样保留。
