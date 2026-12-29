# K134 R2 修复与验证记录

代码端点 `0886ed85`，对比上一版 `57bc354c`。Kubernetes 1.34.0，单节点 Kind，Linux ARM64，安装 Volcano 和 LWS CRD。Controller Manager 和 Router 由本次代码编译，使用本地镜像标签 `ms92-k134-r2`，未使用临时源码覆盖。测试用 downloader 和 runtime 使用已有本地镜像重新打标。

## 四项修复

|位置|旧版表现|本次处理|验证场景|
|---|---|---|---|
|Hash 集成后 `ebbdd717`|长 Pod 名被缩短，Entry 和 Worker 的就绪查找仍使用拼接名|按实例标签选择命名函数，队列键和 Worker 查找一致，过滤其他实例|TestModelServingHashGangRecovery，另测长短名称及 Worker 删除后的就绪回落|
|第 85 笔 `e31cb86b`|Index Role 已回收，迟到的 DELETE 再次清理时报错，待处理记录持续阻塞补建|先核对 UID 和实例。对观察范围内仍存活的成员补齐缺失的 Store 记录。RoleRecreate 下 Role 仍缺失时消费通知，放行补建。保留第 92 笔的缩零保护|TestModelServingPartitionDeletedGroupHistoricalRevision、TestModelServingRolePartitionScaleUp、TestModelServingPodRecovery，另测剩余成员的 Role 和 ServingGroup 清理|
|第 57 笔 `b8d4c935`|刷新可用性时先写 Store，后续无法检测到 Running 变化|统一调用状态更新入口。连续刷新两次只发送一次 RoleRunning|TestModelServingRoleStatusEvents|
|第 91 笔 `d0c7edcc`|缩容保留驱逐下限时，Webhook 放行但 Hash 调谐判定 InvalidHashSpec|新建或变更时仍校验上限。调谐既有对象时不再以当前副本数否定旧下限，保留格式和互斥等校验，不改写 Spec|TestHashRetainedEvictionFloorAfterScale 和下述 4 组集群专项|

## 验证结果

- 全仓 Go 单测使用 `go test -count=1` 覆盖 82 个非 E2E 包，51 个有测试的包通过，31 个无测试文件。Controller 与 Webhook 两个包完整运行 `-race` 通过。
- Python 单测在临时 Python 3.12 容器中运行，81 项通过。
- Index 和 Hash 均验证 Ranktable 挂载及生成、Rollout Guard 阻止更新、解除阻止和清理。
- Index、Hash 分别按 ServingGroup、Role 验证，共 4 组通过。同时保留 partition 和驱逐下限为 3，副本按 5 → 2 → 0 → 2 调整。每轮核对 Spec、Pod 数量和 Ready，另验越界新建与修改被拒绝。
- Controller Manager 主套件以 `-skip '^TestModelCR'` 运行，56/56 通过，无跳过。上一版失败的 5 个顶层用例全部通过，Hash Gang 的 Volcano 和默认调度器子用例均通过。
- 单独运行 `-run '^TestModelCR'`。原始用例中 TestModelCRDisaggregated 通过，TestModelCR 等待 Active 300 秒超时。合计原始 Controller Manager 套件 57/58 通过。这里的范围不含独立 Router E2E。
- 模型已通过 downloader 预缓存。TestModelCR 的 vLLM CPU 容器启动时报 `--block-size=128 requires intel_extension_for_pytorch`。ARM64 镜像的 vLLM 在无该扩展时仅支持 16。临时克隆中只把测试数据 ModelBooster-vllm.yaml 的 block-size 从 128 调到 16，保留全部断言，分支和补丁包不包含此改动。
- 仅改为 16 时模型进入 Active，但请求期间 EngineCore 退出。继续降低 KV 缓存和批量大小并启用 eager 时，预热仍失败。最终在独立克隆使用 block-size 16、dtype float32、max-model-len 4096、max-num-batched-tokens 4096、VLLM_CPU_KVCACHE_SPACE 1 GiB，不设置 enforce-eager，TestModelCR 全部断言通过。真实对话返回 HTTP 200，子资源自愈、更新和清理均通过。这是多参数适配复验，无法据此锁定第二次失败的单一原因。原始结果仍记为 57/58。

## 移植与重放

从 `9c1df837` 开始，先应用 `00-ebbdd717.patch`，再按 [92 笔台账](k134-recovery-92.md) 依序应用 53 份补丁。独立克隆中按顺序执行 git am，每一步排除基线任务书 k134-cherry-pick.md 后与对应提交的树比对，54/54 一致。另用临时 Git 索引重放至代码端点，结果一致。四项修复的专项单测均在对应提交落下后运行通过。

旧版已经移植的分支请按 [CSV](k134-recovery-92.csv) 末两列对照。除独立 Hash 兼容提交外，第 57、85、91 笔各包含一项行为修正。第 92 笔的 datastore 导入已在第 85 笔加入，缩零逻辑不变。其余 49 份移植补丁的稳定 patch-id 与前一版相同。请勿在旧版端点直接重放全包。
