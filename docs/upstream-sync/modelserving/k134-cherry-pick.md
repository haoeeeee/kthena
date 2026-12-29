# 内网 Kthena 移植任务书

请在内网当前产品分支的独立工作分支上完成以下任务。先读完本文件。源分支是外部开发基线，目标是让内网获得相同的 Index 基础实现与 Hash 能力，同时能追溯内网差异。使用现有 Kubernetes 1.34 依赖线。不要升级到 1.37，不从其他分支补 Hash，不开发 Pod Hash 或故障隔离。

## 1. 先识别基线，保留原分支

外部参考仓库为 haoeeeee/kthena，分支 codex/production-1.0-ms-hash-k134。只移植 73148c8c 之后的 10 笔。内网很可能重写了提交历史，同一文件内容可以对应完全不同的 commit SHA。不要尝试让内网 HEAD 回退到外部基线。不要 merge 整条外部历史，也不要先把内部的 34 笔重新打一次。

以下命令在内网仓库根目录使用 Bash 执行，整个任务沿用同一个 shell。每个代码块逐条执行。命令失败先查原因，不继续执行下一条。工作区有未提交修改、正在 merge 或 cherry-pick 时暂停，不清理用户的内容。先确认当前检出的是待集成的内网产品分支。

```bash
git status
git branch --show-current
BASE=$(git rev-parse HEAD)
SRC_BASE=73148c8c11f9cd5a3a097cc240f73c4904c71b03
SRC_TIP=9c1df837a730c826128b241b8aea509ba165952f
AUDIT=$(mktemp -d)
printf 'BASE=%s\nAUDIT=%s\n' "$BASE" "$AUDIT"
git switch -c integration/ms-k134-9c1df837 "$BASE"
```

保存 BASE 和 AUDIT 的输出，重开终端时恢复变量。若分支已存在，先确认是否为之前的任务，禁止覆盖。本指导书是代码基线之后的文档提交，不在待移植的 10 笔内。下面两种方式任选一种，固定使用 SRC_TIP 作为代码终点，避免把文档或后续提交算进去。

### 能访问源仓库或保留原始 SHA 的镜像

按实际情况替换仓库地址。只导入来源分支，不合并。

```bash
git fetch --no-tags https://github.com/haoeeeee/kthena.git refs/heads/codex/production-1.0-ms-hash-k134:refs/remotes/import-k134/source
git merge-base --is-ancestor "$SRC_TIP" refs/remotes/import-k134/source
```

### 离线导入

在能访问源仓库的完整克隆中执行，传递 bundle 和校验文件。包包含该分支可达的完整历史，按内网要求传输。

```bash
git fetch --no-tags origin refs/heads/codex/production-1.0-ms-hash-k134:refs/remotes/origin/codex/production-1.0-ms-hash-k134
git bundle create kthena-k134.bundle refs/remotes/origin/codex/production-1.0-ms-hash-k134
shasum -a 256 kthena-k134.bundle > kthena-k134.bundle.sha256
```

在内网仓库根目录设置目录路径。若使用已交付的离线包，按随包说明校验。两种包的引用名称可能不同，先确认 list-heads 只列出一条来源分支。

```bash
DIR=/实际目录
(cd "$DIR" && sha256sum -c kthena-k134.bundle.sha256)
BUNDLE="$DIR/kthena-k134.bundle"
git bundle verify "$BUNDLE"
git bundle list-heads "$BUNDLE"
REF=$(git bundle list-heads "$BUNDLE" | awk 'NR==1 {print $2}')
git fetch --no-tags "$BUNDLE" "$REF:refs/remotes/import-k134/source"
git merge-base --is-ancestor "$SRC_TIP" refs/remotes/import-k134/source
```

### 两种方式都要核对代码范围

```bash
git rev-parse "$SRC_TIP"
git rev-parse "$SRC_TIP~10"
git log --reverse --format='%H %s' "$SRC_BASE..$SRC_TIP"
```

两个 rev-parse 输出须分别等于 SRC_TIP、SRC_BASE，日志须为下表 10 笔。若内网已经把原始 Git 对象导入，能解析这两个完整 SHA，可以跳过 bundle。若只拿到重写过 SHA 的镜像，优先用 bundle 恢复原始对象，不能凭标题猜 SHA。

## 2. 比较文件内容，记录内网独有修改

即使历史没有共同祖先，也能直接比较两棵树。下面的 diff 使用两个端点，不要换成三点语法。

```bash
git diff --name-status "$SRC_BASE" "$BASE" > "$AUDIT/internal-delta.txt"
git diff --binary "$SRC_BASE" "$BASE" > "$AUDIT/internal-delta.patch"
git diff --name-only --no-renames "$SRC_BASE" "$BASE" | LC_ALL=C sort -u > "$AUDIT/internal-paths"
git diff --name-only --no-renames "$SRC_BASE" "$SRC_TIP" | LC_ALL=C sort -u > "$AUDIT/incoming-paths"
LC_ALL=C comm -12 "$AUDIT/internal-paths" "$AUDIT/incoming-paths" > "$AUDIT/overlap"
cat "$AUDIT/overlap"
git diff --stat "$SRC_BASE" "$BASE" -- pkg/model-serving-controller pkg/controller cmd/kthena-controller-manager pkg/apis/workload
git diff --name-status "$SRC_BASE" "$BASE" -- pkg/model-serving-controller
```

- 外部和内网基线内容相同的文件，直接交给 Git 合并，不必找内网对应 SHA。
- 差异有可能是内网多了修复，也有可能是内网少了功能。先对具体文件执行 git diff "$SRC_BASE" "$BASE" -- 路径，再用 git log -p "$BASE" -- 路径核对原因。内网缺少的旧功能不要默认补回。
- 清单只显示基线差异。即使清单全空，第 1 笔仍然会删除两个基线里共同存在的内部代码。务必额外查看 git diff --name-status --no-renames "$SRC_BASE" 51a973e3 -- pkg/model-serving-controller，登记被移除的内部能力和测试。
- 如需按 patch-id 找重复提交，可执行 git cherry -v "$BASE" "$SRC_TIP" "$SRC_BASE"。历史完全独立时可能较慢。减号是等价补丁线索，加号不能证明功能缺失。压缩提交、拆分、上下文改写和后续回退都需要再核对最终文件。严禁只凭标题或 SHA 跳过。
- 输出一张台账，列为源 SHA、内网对应 SHA、涉及能力、冲突路径、处理方式、内网新 SHA、验证结果。特别登记证书、健康监控、Ranktable、Pod Ranktable、PodDiscovery、Rollout Guard、拓扑调度以及产品特有修复。保存到 AUDIT，不提交内网差异报告到产品仓库。

## 3. 固定顺序，每次只执行一笔

|序号|源提交|处理要点|
|---|---|---|
|1|51a973e3|最大的一笔。ModelServing 原生 Index 控制器、Store、Webhook、插件框架和测试以来源提交的最终文件为基础。保留内网入口、健康监控、证书及独有 API 的必要接线。详见下节。|
|2|86e11332|对齐记录和文件映射。记录中的 SHA 属于外部来源，保持原值，不替换为内网 SHA。|
|3|2d8c0c9d|Manager 和 Router 的 CA 补写重试。保留内网证书来源、轮转、密钥路径和权限策略。已有等价机制时核对失败重试条件。|
|4|46bd7c65|Helm 启动阶段 CA 补写及 tolerations。保留内网镜像、ServiceAccount、挂载、安全配置和自定义 values。|
|5|9756bb56|Autoscaler 指标与扩缩决策采用来源逻辑，保留内网基础设施接线。|
|6|4f5c8c31|AutoscalingPolicy、ModelBooster 准入及关联逻辑采用来源实现，保留产品专有校验。|
|7|b96122b9|保留已经恢复 Ready 的重启 Pod 的指标采集修复。不要因第 5 笔已更新 Autoscaler 就跳过。|
|8|7a7c98a1|对齐 Manager、bootstrap 和 Webhook 测试。保留内网健康检查与证书用例。执行一次 Index 回归。|
|9|39e6f989|Hash 主提交，包含身份、容量滚动及相关 API。保持 Index 默认语义，不要引入独立 1.37 依赖升级。|
|10|9c1df837|Hash 评审修订，含 Index readiness gate 测试适配。不要再应用 2eb6dd8c 或重复叠加同一测试改动。|

以第 1 笔为例。后续只替换 N，按 1 到 10 逐一执行。源 SHA 从固定终点倒推，不会因为内网提交号不同而变化。每次检查打印的短 SHA 和表中一致。

```bash
N=1
C=$(git rev-parse "$SRC_TIP~$((10-N))")
BEFORE=$(git rev-parse HEAD)
git show -s --format='%H %s' "$C"
git diff --stat "$C^" "$C"
git cherry-pick -x "$C"
```

正常成功后直接检查 git show --stat HEAD 和 git status。已提交时不要再执行 --continue。不要用循环一次性 pick。禁止全局 -X theirs、-X ours、整目录覆盖、reset --hard、clean 或强推。

## 4. 发生冲突时按以下步骤处理

```bash
git status
git diff --name-only --diff-filter=U
git ls-files -u
# 逐个文件替换为实际路径
P=pkg/model-serving-controller/controller/model_serving_controller.go
git diff "$C^" "$C" -- "$P"
git diff "$C^" "$BEFORE" -- "$P"
git show ":1:$P"
git show ":2:$P"
git show ":3:$P"
```

对普通 cherry-pick，1 是来源提交父版本，2 是内网当前已集成版本，3 是本笔来源结果。新增或删除冲突某个 stage 不存在是正常现象。先读两份 diff 理解两边意图。

- **原生生命周期冲突**　以本笔来源的调谐入口、Store、身份、版本、扩缩、滚动和删除机制为基础。若 stage 2 只有旧基线逻辑且没有内网特有差异，核实后可对单文件执行 git restore --source="$C" --worktree -- "$P"，随后 git add -- "$P"。仅取本笔结果，不提前取第 10 笔。若存在内网独有修复，先确认来源是否等价覆盖，缺少的行为按新调用路径适配并保留回归测试。
- **删除与修改冲突**　来源删除旧控制器文件时，先查新机制的替代入口。纯旧实现核对后 git rm -- "$P"。内网仍需要的插件、证书或修复先保存其行为和测试，再移到新接口。禁止仅为编译通过删掉内网能力，也不要把两套控制循环同时接上。
- **内网独有文件没有冲突**　仍需检查被替换的注册表、构造参数、事件回调和清理钩子。文件还在不能说明功能仍被调用。内部插件暂时不兼容时，保留原分支和台账，另做独立适配提交，不把旧框架整体移回。
- **API、Chart 和生成文件**　先合并源类型和默认值，保留产品字段。以仓库锁定的工具链重新生成相关 CRD、DeepCopy、client-go，审查差异，避免顺带更新无关依赖。原有 Go 1.26、Kubernetes 1.34、LWS 兼容调用以来源分支为参考。禁止直接覆盖内网 go.mod、go.sum 或升级到最新依赖。
- **空提交**　检查 git status、git diff --cached 和本笔原始 diff。逐项确认已经等价存在，记录依据后才可在仍处于 cherry-pick 状态时 git cherry-pick --skip。若因误选本地版本导致空提交，重新应用正确差异。缺少真实业务语义时暂停该笔并列明待决点。
- **解决完成**　只 stage 本笔涉及的文件。运行下面检查，未解决路径必须为空。若需要放弃正在冲突的单笔，使用 git cherry-pick --abort，核实 HEAD 等于 BEFORE。已成功的前序提交不应被重置。

```bash
git diff --name-only --diff-filter=U
git diff --cached --check
git diff --cached --stat
git cherry-pick --continue
git log -1 --format='%H%n%B'
git status --short
```

检查提交消息或台账能回溯完整来源 SHA。若冲突解决后 -x 未留下来源，在台账中补齐。每笔完成后记录结果，再切换 N。

## 5. 验证与交付

第 1、8、10 笔完成后执行相应范围的测试。其他提交至少检查受影响包。若内网依赖不可用，单独记录缺少的模块和版本，不得通过更换版本、删除断言或关闭校验绕过。

```bash
go test -mod=readonly -count=1 ./pkg/model-serving-controller/... ./pkg/apis/workload/... ./pkg/controller/... ./cmd/kthena-controller-manager/...
go test -mod=readonly -count=1 ./pkg/webhook/... ./cmd/kthena-router/... ./pkg/autoscaler/... ./pkg/model-booster-controller/...
go build -mod=readonly -o "$AUDIT/kthena-controller-manager" ./cmd/kthena-controller-manager
helm template ms-k134 charts/kthena --set workload.enabled=true > "$AUDIT/rendered.yaml"
git diff --check "$BASE" HEAD
git diff --stat "$SRC_TIP" HEAD -- pkg/model-serving-controller pkg/apis/workload pkg/controller cmd/kthena-controller-manager
git log --reverse --oneline "$BASE..HEAD"
git status --short
```

逐项解释相对来源分支的差异。补验默认 Index 存量对象不因升级被误删，Hash 创建、扩缩、滚动、恢复、Controller 重启和 Worker Ready 变化。验证证书加载、健康检查以及内网需要的插件实际执行。没有真实集群结果时标明未测。

**交付边界**　这 10 笔只构成 Kubernetes 1.34 的 Index + Hash 中间基线。外部第 1 笔有意移除部分内部能力，后续这 9 笔没有完整恢复它们。若当前只要求同步基线，可在独立分支保留明确的待恢复项，绝不能将其标为可替换生产版本。不要自行补入其他外部分支的 34 笔、强行回合内网全部历史，或直接部署、推送。最后报告 10 笔映射、冲突处置、测试结果、未恢复能力及需要人工决定的问题。
