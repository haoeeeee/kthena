# ModelServing 一键故障隔离：恢复范围、脱管方式与实例命名

> 方案对比稿。文中的隔离 Annotation 为拟议接口，当前 Kthena 尚未实现。

## 背景与示例

客户使用自研 balancer 管理 Prefill 和 Decode 实例，启动脚本会从 Pod 名称中解析序号。发生故障时，ERS 希望保留原 Pod 用于排查，Kthena 需要补回推理容量。原 Pod 仍占用名称，原进程也可能继续运行。

假设 `demo-0` 组内的 `decode-1` 有一个 Entry 和一个 Worker，现在 Worker 发生故障。同组还有自研 balancer、Prefill，以及两个健康实例 `decode-0`、`decode-2`。

**同一个 Worker 故障，需要分别决定保留哪些现场、重启多大范围，以及如何命名替代实例。** 前两项由排查需求和推理引擎能力决定，最后一项影响启动脚本和 balancer 的识别方式。

| ERS 选择的隔离范围 | ERS 保留的原 Pod | Kthena 的恢复选择 |
| --- | --- | --- |
| Pod | 仅故障 Worker | 引擎支持热替换时只补 Worker，否则重建所属 Role |
| Role 实例 | `decode-1` 的 Entry 和全部 Worker | 重建一个完整的 Decode 实例 |
| ServingGroup 实例 | `demo-0` 中包括 balancer 在内的全部 Pod | 重建整套服务，由上游切换入口 |

## 一、Pod 级隔离：只补一个 Worker 有哪些限制？

ERS 保留故障 Worker。若要让原 Entry 继续运行，Kthena 可以在同一个 `decode-1` 内补建 Worker，给新 Pod 名称追加 Hash 以避开重名。

![原 Entry 继续运行，Kthena 新建带 Hash 的 Worker，ERS 保留原 Worker](./images/pod-isolation/worker-hash.png)

**启动脚本还能从 Pod 名称读到正确的序号吗？**

假设客户按 `-` 分割 Pod 名称，从右往左读取 Worker Index、Role Index、Role Name 和 Group Index。追加 Hash 后，原来各字段的位置都变了。

```text
原 Worker    demo-0-decode-1-1
新 Worker    demo-0-decode-1-1-a7k9
```

沿用原脚本，最后一段会从 `1` 变成 `a7k9`，倒数第四段会从 `0` 变成 `decode`。若脚本用这两段设置 `--node-rank` 和 Group Index，引擎可能启动失败。只替换 Worker 时还需沿用原 Entry 的 Role ID。

如果每个 Pod 对应一个推理节点，客户可以调整启动脚本，直接用 Kthena 注入的 `WORKER_INDEX` 设置节点序号。

**新 Worker 启动后，原引擎能否继续推理？**

移除 OwnerReference 不会断开旧 Worker 的通信。即使新 Worker 仍使用 Rank 1，原 Entry 也未必能把它加入已有通信组。若多机 vLLM 没有验证过成员热替换能力，建议 ERS 只保留故障 Worker，Kthena 删除仍受管的原 Entry，重建完整 Role。此时可采用下节任一命名方式。

## 二、Role 级隔离：如何保留原实例并重建？

**ERS 保留 `decode-1` 的原 Entry 和原 Worker，Kthena 新建一个 Entry 和一个 Worker。** 其余两个 Decode 实例保持不变。

如果先移除 Worker 的 OwnerReference，Kthena 可能立即补建 Worker，甚至按恢复策略删除待保留的 Entry。为避免这种情况，**先暂停目标实例的自动补建和删除，等原实例的所有 Pod 脱管后再统一补位**。两种做法的区别在于谁负责逐个 Patch Pod。

| 操作 | 方式 A · ERS 执行脱管 | 方式 B · Kthena 执行脱管 |
| --- | --- | --- |
| 发起 | ERS 在 ModelServing 上写入 `isolation-pause` | ERS 在 ModelServing 上写入 `isolate`，只需提交一次请求 |
| 暂停 | Kthena 暂停目标实例并回写 `isolation-paused`，ERS 等待本次确认 | Kthena 在处理请求时先暂停目标实例 |
| 脱管 | ERS 逐个 Patch 原 Entry 和 Worker | Kthena 逐个 Patch 原 Entry 和 Worker |
| 补位 | 全部成功后，ERS 移除暂停请求，Kthena 核实后清除确认并补位 | Kthena 核实全部脱管，记录请求已处理并补位，避免重复隔离新实例 |

下面两种 Annotation 只用于一次隔离操作，完成后清理。`op-42` 是本次操作的唯一 ID。重试时还要核对原实例身份，避免误操作同名替代实例。

**方式 A 适合由 ERS 掌控脱管和失败重试。** ERS 只写第一项，等 Kthena 回写的操作 ID 和目标都匹配后，才开始修改 Pod。

```yaml
metadata:
  annotations:
    workload.kthena.io/isolation-pause: "op-42:demo-0/decode-1"   # ERS 请求
    workload.kthena.io/isolation-paused: "op-42:demo-0/decode-1"  # Kthena 确认
```

**方式 B 适合简化 ERS 调用。** Kthena 主动解除自己对原 Pod 的管理关系，负责失败重试和结果反馈。ERS 负责保留现场、排查和最终清理。

```yaml
metadata:
  annotations:
    workload.kthena.io/isolate: "op-42:demo-0/decode-1"  # ERS 请求
```

两种方式都按原 Pod UID 清单操作。执行方仅移除指向当前 ModelServing 的 OwnerReference，清理 `scheduling.k8s.io/group-name` 和 `volcano.sh/task-spec` 两个 Annotation。若存在同名的 `volcano.sh/task-spec` Label，也一并清理。部分失败时保持暂停，只重试未完成的原 Pod。

**以下三种方案是 Kthena 统一命名规则的备选设计。** ERS 只指定本次隔离的目标，不选择命名策略。Kthena 对所有 ModelServing 使用同一套规则，无需逐个配置开关。

### 方案一：保留 Role Index，Pod 名称追加 Hash

新旧实例都叫 `decode-1`。新 Entry 和新 Worker 分别追加 Hash，避开原 Pod 占用的名称。

![ERS 保留原 decode-1 的两个 Pod，Kthena 新建两个带 Hash 的 Pod，新旧 Role ID 相同](./images/pod-isolation/role-hash.png)

**好处**　受管 Role 编号仍为 0、1、2，扩缩容和灰度升级可以沿用原来的编号边界。

**主要限制**

- **路由识别**　保留现场的旧 Entry 可能仍在运行。若 balancer 只识别 Group 和 Role 编号，新旧入口都会被识别为 `demo-0 / decode-1`。需要按实际注册记录摘除旧入口，防止旧实例重新注册或延迟注销时误删新入口。
- **启动脚本**　Entry 和 Worker 的名称都增加了后缀，两者都可能遇到前述的序号解析问题。

**适用场景**　业务需要固定 Role 编号，balancer 能区分同编号的新旧入口，且脚本兼容 Pod 后缀。

### 方案二：统一分配可用的数字 Index

**每次新建完整 Role 实例，都在允许的编号范围内选择最小的空闲 Index。** 首次创建、扩容、故障重建和滚动升级共用这一规则。分配时只看编号是否被占用，无需判断是否发生过隔离。

副本数和编号占用分开计算。副本数决定要建几个实例，编号占用决定可以用哪个名字。在同一 Group 的同一 Role 下，只要原实例还有 Pod 存在，或编号已被创建中的实例预留，该编号就不可分配。

例如，需要新增一个正式副本时，若 0、1、2 都被占用，就分配 3。无论 1 是正常实例还是 ERS 保留的旧实例，结果都一样。若 1 已释放，则优先使用 1，其他实例无需改名。

![ERS 保留原实例的两个 Pod，Kthena 新建 decode-3 的两个 Pod](./images/pod-isolation/role-skip.png)

**对存量服务的影响**

- **启动与路由**　Pod 名称格式不变，脚本仍能解析数字。但若用 Role Index 做数组下标、计算端口或绑定同号 Prefill，编号 3 可能越界或找不到对端。若隔离第一个 Role 的 0 号实例，当前 HPA/KEDA 选择器还可能选中旧 Entry，需改为每组只选一个有效的受管 Entry。编号位数增加时也需检查名称长度。
- **扩缩容**　受管副本数为 3 时，有效编号可能是 0、2、3。固定遍历 0 到 2 的 balancer 会漏掉 3。正式副本和 `maxSurge` 临时副本共用占用记录，临时副本仍遵守滚更预留范围。高编号的正式副本不能在滚更结束时被当作临时副本回收。
- **灰度升级**　设 `partition=2`，0、1 运行 V1，2 已升级至 V2。按现有 `Index < partition` 规则，3 会落到保护范围外。若隔离不能推进灰度，3 必须继承 1 在本轮升级中的保护，控制器重启后也要保留该关系。

**兼容与回退**　存量实例不改名，补建同一实例的 Worker 或重试创建时沿用已分配的编号。控制器重启、缩到 0 再扩容后仍按实际对象和预留记录判断占用。复用编号前还需确保旧路由注册已失效。回退前须确认旧控制器不会误删保留现场或重复分配已占用编号。

### 方案三：Role Index 完全随机

**不建议直接将随机 ID 作为统一规则。** 若采用该方案，所有新建的完整 Role 实例都使用随机 ID，存量服务在普通扩容和滚动升级时也会遇到命名变化。下图中，原有的 `decode-0`、`decode-2` 与新建的 `decode-d2x7n` 同时运行。

![ERS 保留原实例的两个 Pod，Kthena 以随机 ID decode-d2x7n 重建两个 Pod](./images/pod-isolation/role-random.png)

**对存量服务的影响**

- **启动与路由**　Worker Index 仍是数字，但 Role ID 已不能按整数解析。改用纯数字随机数也有风险，例如 `decode-58321` 可能导致端口或数组越界，旧控制器还会把 58321 当作升级序号。建议随机部分以字母开头，便于区分两种格式。
- **扩缩容**　新建完整实例时分配随机 ID，避开在用、创建中和已隔离的 ID，并检查名称长度。同一实例的 Entry 和 Worker 共用一个 ID，重试和重启后继续复用。缩容时若健康状态和删除成本相同，可按实例创建时间决定顺序。
- **灰度升级**　随机 ID 没有先后顺序，现有 `partition` 和比例滚更规则无法直接沿用。例如改为保留两份 V1 可以维持旧版本数量，却无法保证保护原来指定的两个实例。

**兼容与回退**　先让控制器、插件、balancer 和监控都能同时识别数字和随机 ID，并解除对 0 号 Entry 的依赖，再统一调整新实例的命名规则。现有健康实例不改名，补建 Worker 沿用所属实例的 ID。当前控制器可能在滚更时跳过随机 ID，内置 Headless Service 插件也可能拒绝创建 Entry。若回退到只支持数字编号的版本，须先将随机实例逐批替换为数字实例，或切流后下线随机实例。

## 三、Group 级隔离：同样有三种命名选择

整组隔离时，两种方式都只需把目标从 `demo-0/decode-1` 改为 `demo-0`。例如方式 B 的 `isolate` 值为 `op-43:demo-0`。上游先摘除旧 balancer，等组内 balancer 和所有 P/D 实例的 Pod 全部脱管后，Kthena 才统一重建。

| 方案 | 新 Group | 新 Worker 名称示例 | 主要影响 |
| --- | --- | --- | --- |
| 保留 Group Index，Pod 加 Hash | `demo-0` | `demo-0-decode-1-1-a7k9` | 名称解析可能错位，上游仅靠组号无法区分新旧入口 |
| 分配最小可用 Group Index | `demo-1` | `demo-1-decode-1-1` | 上游要能发现非连续组号，换号可能改变灰度保护范围 |
| Group Index 完全随机 | `demo-x7k9m` | `demo-x7k9m-decode-1-1` | 脚本和上游需接受字符串组号，按编号划分灰度的规则需要调整 |

表中固定组内 Role 编号，只比较 Group 层的变化。存量服务同样需要验证非连续编号或新旧 ID 混用时的上游发现能力。若没有备用组，摘流到新组可用之间会有服务中断。

## 结论

对固定成员的多机 vLLM，建议按完整 Role 恢复，优先评估统一分配可用数字编号的方案。若存量 balancer 只能识别连续编号，仍需适配。

恢复成功以旧实例不再接收新流量、真实请求能通过 balancer 完成 P/D 推理为准。
