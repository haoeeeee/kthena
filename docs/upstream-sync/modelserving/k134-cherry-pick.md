# 内网 Kthena 移植任务书

**移植前必读**　[四项修复和验证结果](k134-kind-validation.md)。R2 在第一阶段后增加了 Hash 兼容补丁，第 57、85、91 笔已经包含其余三项修复。

请在内网当前产品分支的独立工作分支上完成以下任务。先读完本文件。源分支是外部开发基线，目标是让内网获得相同的 Index 基础实现与 Hash 能力，同时能追溯内网差异。使用现有 Kubernetes 1.34 依赖线。不要升级到 1.37，不从其他分支补 Hash，不开发 Pod Hash 或故障隔离。

## 1. 先识别基线，保留原分支

第一阶段参考仓库为 haoeeeee/kthena，分支 codex/production-1.0-ms-hash-k134。R2 的补丁来自本地 codex/production-1.0-ms-hash-k134-r2，第二阶段请使用新版离线包或含 R2 的 Git 仓库。第一阶段只移植 73148c8c 之后的 10 笔，第二阶段按第 6 节逐笔核对并恢复内部改动。内网很可能重写了提交历史，同一文件内容可以对应完全不同的 commit SHA。不要尝试让内网 HEAD 回退到外部基线。不要 merge 整条外部历史，也不要先把内部的 34 笔重新打一次。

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

## 5. 第一阶段验证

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

**阶段边界**　这 10 笔只构成 Kubernetes 1.34 的 Index + Hash 中间基线。第 1 笔可能无冲突地删除内部能力。保存这 10 笔的映射和测试结果，记录当前 HEAD，再执行第 6 节。已经完成基线移植的分支直接从第 6 节开始。

## 6. 第二阶段逐笔恢复内部改动

第一阶段验证完成后，先核对并按需应用 `00-ebbdd717.patch`，再处理下列 92 笔。请先阅读[92 笔处理记录](k134-recovery-92.md)并加载[完整 SHA 映射和验证依据](k134-recovery-92.csv)。第一阶段已完成时，优先比对表中的 53 笔适配后提交，逐项核实 39 笔跳过依据。

**内部已有能力和有效修复默认保留。** 按原提交顺序逐笔审查，需要恢复的逐笔执行 `git cherry-pick -x`，解决冲突后验证。社区已经等价实现的只记录证据。每笔都要有结论，不能因 SHA 不同、代码重构、补丁冲突或测试难移植就丢弃原需求。

### 6.1 确定清单和对照版本

外部参考清单取自下列范围，按第一父链从旧到新共 92 笔。它们位于第一阶段来源基线之前。此前筛出的 34 笔只是一部分，不作为恢复范围的上限。

```bash
git log --first-parent --reverse --format='%H %s' 54527931..73148c8c > "$AUDIT/reference-92.txt"
wc -l "$AUDIT/reference-92.txt"
git rev-parse HEAD
```

1. 用第一阶段记录的 BASE 找到对齐前的内网产品版本。按内网真实分叉点到 BASE 的历史列出内部改动，包含合并引入的独有修改。将参考清单逐项映射到内网提交，补列内网独有项。外部有而内网没有的标记为“仅参考”，不擅自引入。内网没有对应 SHA 时按标题、补丁、文件内容、原测试和最终行为找对应关系。
2. 固定并记录三个版本的完整 SHA，分别为对齐前内网 BASE、待比较的社区 main 快照和当前集成 HEAD。第一阶段取自社区 09aec0f1，实际集成还包含 Hash 及其他适配。用更新的 main 评估是否需要社区 PR 时，另记该版本。内网没有 main 对象时，标记“社区待核实”，不要把集成分支当作纯 main。
3. 在工作分支上检查实际代码。部分内部提交虽然仍在 Git 祖先中，内容已被第一阶段替换。反过来，社区可能通过不同 SHA、合并提交或重构提供了相同行为。不要仅靠 git cherry、merge-base、标题或祖先关系决定取舍。

### 6.2 每笔提交按以下规则处理

|类别|判断方法|执行动作|
|---|---|---|
|内部特性、插件、安全整改、代码规范|确认内部终点仍保留的要求及相关调用入口|目标缺少就优先直接 cherry-pick，逐处解决冲突。安全约束、代码规范和配套测试一起保留。|
|内部特性专属的问题修复或优化|问题只在内部插件、生产接线或内部功能上成立|先恢复对应特性，再按依赖顺序逐笔 cherry-pick 修复。社区没有此特性不能作为跳过理由。|
|通用问题，社区仍存在，内部已修复|明确触发条件、错误结果和原修复，优先用内部回归用例验证|目标仍缺修复就 cherry-pick 并适配，验证后单列社区 PR 候选。内部交付无需等待 PR 合入。|
|通用问题，社区已修复或已有等价实现|核实当前目标也覆盖同一场景，包括边界条件和失败路径|代码相同或行为等价都只登记对应提交、代码位置和测试证据，不重复应用。若只有更新的 main 已修，当前目标仍需补齐，优先移植适用的社区修复。|
|仅部分覆盖、混合提交或后续已替代|按独立改动点拆开，看内部最终版本是否仍保留该要求|保留缺失部分，已覆盖或明确撤销的部分记录依据。若后续提交替代前一实现，保留最终行为与来源映射，避免复活已撤销逻辑。|
|内外部行为有产品语义冲突|同一输入下两边结果不同，无法同时满足|列出具体场景、双方结果、用户影响和建议，交由负责人决定。普通文本冲突自行解决。|

例如，内网启用 pod-discovery 时，既要检查插件文件和注册，也要检查 Pod 创建时的挂载、运行时 IP 更新和重试。后续修复跟随插件恢复。若某个通用修复在 main 和集成目标中都已通过原问题的回归用例，记录证据即可。若内网已明确撤销一项早期实现，不要因某笔旧补丁能成功应用就恢复它。

### 6.3 逐笔执行和验收

本阶段的来源优先使用**对齐前的内网原始提交**。不再使用第 3 节按 SRC_TIP 倒推 10 笔的公式。下列命令每次只处理一笔，先检查工作区干净并确认该笔需要恢复。

```bash
git status --short
read -r -p '输入已核实的内网源提交 SHA ' C
git show -s --format='%H %P %s' "$C"
git show --stat "$C"
git show "$C"
```

确认是单父提交后再执行。若是合并提交，先核对父链和实际引入的改动，优先选取其中独立的源提交，避免整批重复合入。

```bash
BEFORE=$(git rev-parse HEAD)
git cherry-pick -x "$C"
```

- 冲突按第 4 节逐文件处理。此时 stage 2 是已对齐的目标，stage 3 是旧内部提交。**保留目标现有的社区生命周期和 Hash 主路径，把内部能力或修复适配到新入口。** 不要用旧版整个 Controller 覆盖目标。无法直接应用时，按原意单独适配并在提交消息注明原始完整 SHA 和调整原因。
- 成功后执行 `git diff --check "$BEFORE" HEAD` 和 `git diff --stat "$BEFORE" HEAD`。验证相关测试及受影响调用链，尤其检查无冲突合入后入口是否实际调用、内部功能是否仍生效，以及 Index 和 Hash 是否互相影响。原测试失效时迁移场景和断言，不能仅因旧函数不存在就判为已修复。
- 每处理一笔就更新台账，再处理下一笔。缺少验证环境时记录阻塞，不标记为等价。未经确认不要按旧结论批量跳过，也不要将多笔无关改动压成一个提交。

### 6.4 交付与后续 v1.2.0 迁移

在内网保存台账，每行记录参考序号、内网源 SHA、类别、原问题或能力、社区版本和证据、集成前是否缺失、处置、冲突处理、新 SHA、测试结果、社区 PR 建议。对一笔多项或多笔合并的情况保留完整映射。汇总时分别统计提交数和独立问题数。内部专有插件及安全实现不随通用问题对外提交。

全部处理后复跑第 5 节验证，核对所有内部独有改动和待决项，报告仍未恢复或未验证的能力。未经授权不推送内网分支、不部署、不向社区提交 PR。

切换到已含 Hash 的 v1.2.0 时，以该版本为新基线。按台账复核内部特性和仍需保留的修复，优先逐笔移植本次已适配的内部提交。届时已等价覆盖的逐笔登记后跳过，不重复应用第一阶段的整体替换或 Hash 引入提交。
