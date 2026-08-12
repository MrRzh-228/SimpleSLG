---
name: slg-deliver-next-stage
description: 按项目计划通过分级模型和子代理自动交付下一个尚未完成的 SLG 开发阶段：实现代码与文档、运行 rebar3 门禁，由 gpt-5.6-sol high 执行一次完整初审、修复和一次增量复审，最后生成简体中文 Git commit message 并提交到当前本地分支。用于“按计划继续下一阶段”“完成下一阶段并 review、修复、提交”等端到端交付请求；仅开发功能或仅评审时分别使用 slg-feature-development 或常规代码评审流程。
---

# SLG 下一阶段交付

## 执行契约

完整执行“确定范围 → 开发与文档 → 快速验证 → 初审 → 修复与唯一复审 → 稳定态完整门禁 → 本地提交”。除非遇到需要用户决定的范围歧义、平台权限审批或无法消除的外部阻塞，不在步骤之间等待确认。

不得把“下一阶段”解释为提前实现计划外能力。不得推送远端、创建 PR、改写历史或自动 amend。

## 模型与代理编排

按下表分配模型，不依赖当前主会话的模型级别。设置模型覆盖时使用有限上下文或 `fork_turns: "none"`，并在任务消息中提供基线 commit、目标阶段、相关文件和验证结果；禁止使用继承完整历史的 `fork_turns: "all"` 搭配模型覆盖。

| 工作阶段 | 模型 | reasoning effort | 选择理由 |
|---|---|---|---|
| 范围识别、阶段计划 | `gpt-5.6-terra` | `medium` | 以仓库检索和计划核对为主，输出明确边界即可 |
| 普通代码、测试和文档实现 | `gpt-5.6-terra` | `high` | 需要完整纵向切片推理，但尚不涉及最高风险一致性决策 |
| 高风险代码实现 | `gpt-5.6-sol` | `high` | 涉及跨节点 owner、lease/epoch fencing、事务/outbox、幂等恢复、协议兼容或 migration 恢复时强制升级 |
| Windows/Docker 门禁执行与结果归档 | `gpt-5.6-terra` | `medium` | 操作确定、以命令执行和证据记录为主 |
| 初次 `/review` 等价差异评审 | `gpt-5.6-sol` | `high` | 强制要求，不得降级或由开发代理自审替代 |
| Review Bug 修复与回归测试 | `gpt-5.6-sol` | `high` | 强制要求，由 Sol 根据原始 finding 修改代码和测试 |
| 修复后的唯一复审 | `gpt-5.6-sol` | `high` | 只执行一次，只检查原 finding、修复增量及相邻路径 |
| 暂存、中文提交信息与本地提交 | `gpt-5.6-terra` | `medium` | 依据已确认差异执行确定性的 Git 交付步骤 |

协调者负责阶段顺序、共享工作区写入权和停止条件。优先复用至多三个长期代理：一个 Terra 协调/验证代理、一个开发代理、一个 Sol high Review/修复代理；使用 follow-up 继续同一职责，禁止为每条 finding 或每条门禁重复创建代理。开发、Review 和修复必须串行执行，不允许多个写代理同时编辑相同文件。Review 代理先只读并返回结构化 finding，再以 Sol high 身份修复原始 finding。

若平台没有目标模型、无法设置 `high`，或没有可用子代理槽位，停止对应阶段并报告能力阻塞；不得静默降级 Review 或 Bug 修复模型。子代理不得自行提交，只有完成最终复审和门禁后才进入统一提交阶段。

## 时间、Token 与环境预算

1. 在当前 `doc/stage-N-*.md` 维护精简门禁账本，记录命令、对应 HEAD/影响文件、环境和结果，不粘贴完整日志。代理交接先读取账本；代码、配置及依赖未改变时，不重复执行已通过的同一命令。
2. 开发和 Review 修复循环只运行 compile、受影响模块的 EUnit/CT 与 `git diff --check`。完整 EUnit、相关 CT suite 和 xref 只能在唯一复审及其 P0/P1 修复结束、代码进入稳定态后运行。
3. 完整差异初审只执行一次，初审修复后只允许一次增量复审。复审只检查原 finding、修复增量及相邻调用路径，不得重新扫描未变化的完整 diff，也不得启动第三轮 Review。
4. Review `.proto`、生成配置、调用层和协议测试；确定性生成的 `*_pb.erl` 只做来源/一致性检查，除非与 schema 不一致，否则不把全文送入模型语义审查。
5. migration 先以纯函数/EUnit 验证 canonical 表达式和组合边界；真实 MySQL 只验证数据库特有语义。一个阶段只创建一次隔离 schema，复用已经运行的 Compose 服务，结束时统一清理；禁止对开发者现有数据库试跑未提交 migration。
6. 不为单个 CT case 重启 Compose、重新构建镜像或重新下载依赖。相同命令失败时先分析失败层级；只有代码、测试、配置或外部状态变化后才重跑。
7. 代理只读取本职责需要的源文件、规则和 references；通过路径、基线和结构化摘要交接，不在代理消息中粘贴完整生成文件、完整测试日志或重复的仓库规则。

## 权限与审批策略

1. 项目范围内的必要命令由协调者自主判断。确认需要沙箱外权限时，直接发起最小范围 escalation，不先在聊天中再次征求是否执行。
2. 首次遇到可重复且安全的命令族时，请求持久、窄范围的 prefix rule；后续优先使用已经批准的 `rebar3`、`git` 和 `docker compose` 前缀。不得申请通用 PowerShell、任意脚本解释器或破坏性命令前缀。
3. 优先使用直接命令，避免用 `powershell -Command`、管道、变量拼接或复合 shell 包装已批准命令，因为包装会破坏 prefix 匹配并产生重复审批。
4. Docker 操作统一通过项目 `docker compose` 服务完成并复用已启动容器；避免临时 `docker run`/`docker exec` 命令族。能在 Windows Erlang 中验证的门禁不得为方便而升级到 Docker。
5. 普通 workspace 读写先在沙箱内执行；只有已知 Docker named pipe、受限网络、GUI 或实际 sandbox failure 才升级权限。相关独立检查可批量发起，但不得扩大目标路径或权限范围。
6. `-a never` 及项目工作流不能代替宿主平台批准。协调者可以自主决定并发起审批、复用已批准规则，但平台显示的批准交互仍必须由用户或管理员完成；不得绕过或声称已自行批准。

## 1. 建立基线并确定阶段

1. 读取根 `AGENTS.md`、`doc/project-implementation-plan.md`、最近阶段文档和 `git log`。
2. 记录开始时的分支、`HEAD`、`git status --short` 和已有差异。已有改动默认属于用户；只把能够由计划、文档或本次实现证明属于当前阶段的文件纳入交付。
3. 用代码、migration、协议和测试交叉验证计划中的完成状态。选择首个尚未满足完成门槛的阶段；不要仅凭计划书中的“已完成”文字判断。
4. 若已有未提交改动正是该阶段，基于它继续；若与目标阶段无关，保留且不暂存。若文件内改动重叠且无法安全拆分，停止提交并说明边界。
5. 写出本阶段的成功条件、明确不做事项、权威状态、owner、幂等键、事务边界、失败与恢复语义及所需门禁。

## 2. 实现代码和文档

1. 使用 `$slg-feature-development` 按最小纵向切片实现协议、领域行为、公开 facade、状态 owner、持久化、投影/推送与测试。
2. 改变 OTP application 边界、Partition 映射、owner 模型或数据权威时，先使用 `$slg-otp-architecture`。涉及多节点、lease/fencing、故障恢复或一致性时，同时使用 `$slg-distributed-verification`。
3. migration 只前向新增；Protobuf 字段保持兼容；生成文件通过项目生成流程更新，不手工修改。
4. 关键业务和基础设施代码按根规则添加中文设计意图注释。
5. 新建或更新 `doc/stage-N-*.md`，同步项目计划中的实际完成状态、行为边界、恢复策略和实际验证结果。不得提前标记尚未通过门禁的阶段。

## 3. 开发态快速验证

1. 先执行 `git diff --check` 和受影响范围的快速测试。
2. Windows Erlang 环境可验证的项目优先在 Windows 运行。为避免与 Docker 产物或 NIF 混用，设置独立的 `REBAR_BASE_DIR`（例如 `_build/windows`）；若受控环境注入无效代理，只在当前命令进程清除代理变量。
3. 只运行 `rebar3 compile`、受影响 EUnit/CT case 和生成物一致性检查；此时禁止运行完整 EUnit、完整 CT、xref、Dialyzer、release 或 Compose 全拓扑冒烟。
4. 开发态仅在聚焦真实 MySQL/Redis、Linux NIF 或多节点故障 case 必须运行时使用 Docker；release 和 Compose 全拓扑统一延后到稳定态。`-a never` 不能绕过宿主平台或 Docker named pipe 的权限审批；需要审批时直接发起最小范围审批。
5. 记录每条实际执行的命令和结果；未运行项不得写成已通过。

## 4. Review 本阶段差异

开发完成后立即由新的 `gpt-5.6-sol`、`reasoning_effort: high` 子代理进行一次独立的 `/review` 等价差异评审：

1. 以步骤 1 记录的 `HEAD` 和工作区基线为界，查看 `git diff --stat`、`git diff --name-status`、完整 diff、未跟踪文件和生成文件来源。
2. 按根 `AGENTS.md` 的 Code Review Rules 检查正确性、MySQL 权威、owner/epoch fencing、事务/outbox、幂等、恢复、监督树、阻塞 callback、mailbox 上限、协议兼容、安全和 migration 可重入性。
3. 将发现写成可操作项，包含 `P0`～`P3`、文件与行号、触发场景、影响和修复方向。不要把纯格式偏好当作阻塞问题。
4. 同时审查测试是否能证明成功路径、重复投递、缓存失效、旧 owner、进程/节点中断及事务边界；不要只审查生产代码。

## 5. 修复并复审

1. 将 Review 原始 finding 交给 `gpt-5.6-sol`、`reasoning_effort: high` 修复代理，修复所有属于本阶段的 `P0`、`P1` 和 `P2`；为缺陷增加能复现问题的测试。
2. 初审问题修复后重新运行受影响测试和静态检查，然后由 `gpt-5.6-sol high` 执行唯一一次增量复审；不得重新读取完整阶段 diff。
3. 复审发现的 `P0`、`P1` 必须修复并运行受影响测试；复审发现的 `P2`、`P3` 写入阶段文档的“后续事项”并在最终报告中列出，本轮不修复。
4. 完成复审 P0/P1 修复和受影响测试后直接进入第 6 步，不再执行 Review。若 P0/P1 依赖用户决策、外部服务或权限且无法修复，保留未提交状态并报告阻塞。

## 6. 稳定态完整门禁

只有同时满足以下条件才进入稳定态：

- 阶段范围已经冻结，没有开发或修复代理继续写文件；
- 初审 P0～P2 已修复，唯一复审已结束，复审 P0/P1 已修复；
- compile、受影响 EUnit/CT 和 `git diff --check` 已通过；
- migration、Protobuf schema 与生成物一致，测试依赖已就绪。

进入稳定态后执行一次完整 `rebar3 eunit`、一次相关 Common Test suite 和一次 `rebar3 xref`。第 13～14 周或计划书明确要求时，再执行完整 CT、Dialyzer、目标 release 和 Compose 验证。

完整门禁失败时立即退出稳定态：先定位根因、修复并运行最小复现与受影响测试；这些通过且范围再次冻结后，只重跑失败门禁及其依赖门禁。相同失败在输入和环境未变化时不得重跑；疑似外部抖动最多原样重试一次，仍失败则停止提交并报告证据。

## 7. 生成中文提交并提交本地分支

1. 提交前重新检查 `git status --short`、`git diff --check`、最终 diff 和测试结果，确认没有密钥、凭据、临时日志、构建产物或无关改动。
2. 只暂存本阶段文件。禁止用 `git add -A` 或 `git add .` 混入步骤 1 已识别的无关改动；需要时逐文件或逐 hunk 暂存。
3. 根据已暂存差异生成简体中文 Conventional Commit：标题使用 `<type>(<scope>): <中文摘要>`，正文说明关键不变量、migration/协议影响和测试结果。标题保持简洁，不写“更新代码”等空泛描述。
4. 检查 `git diff --cached` 后执行一次普通 `git commit`。不 push，不 amend。
5. 用 `git log -1 --oneline` 和 `git status --short` 验证提交结果，报告 commit hash、提交标题、已通过门禁、未运行门禁及工作区剩余改动。

## 提交停止条件

出现以下任一情况时停止在提交之前：

- 初审列出的 `P0`～`P2` 尚未修复，或唯一复审列出的 `P0`/`P1` 尚未修复；复审新增的 `P2`/`P3` 记录后不阻塞本次提交；
- 必需门禁失败，且失败不能证明为与本阶段无关的既有问题；
- 无法把本阶段改动与用户已有改动安全分离；
- migration、协议或生成文件与源文件不一致；
- 当前处于 detached HEAD，或提交将覆盖、改写已有历史。
