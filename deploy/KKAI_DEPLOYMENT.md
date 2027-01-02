# Sub2API 本地构建与蓝绿发布手册

文档版本 21（2026-12-30）

日常开发使用 `develop`，生产交付使用对应官方版本的 `release/vX.Y.Z-kkai`。工作站共用手册和 `develop` 的 `deploy/KKAI_DEPLOYMENT.md` 同步维护。已有发布工作区可以保留随历史提交归档的旧手册。发布工作区的旧规则与本版冲突时，按本版第 0、1、4 章选择分支并执行双分支推送和核验，实际发布仍须满足匹配控制器的全部门禁。

**日常发布默认执行第二期流程。** 从第 0 章判定授权和模式。应用变更按第 1–4 章核对基线、范围和提交，再按第 6–11 章执行。仅官方升级走第 5 章。新工作区也按本手册执行，无需依赖旧对话或未跟踪的项目规则。

| 用户指令 | 默认执行边界 |
| --- | --- |
| 开发、修复、测试、仅本地提交 | 在 `develop` 工作，只在获准时提交本次改动。保留其他工作区和未完成改动。 |
| “推送”“推送代码”“提交推送”“提交代码” | 未要求上线时按第 1.1 节同步源码，默认只推送 `develop` 到 `fork/develop`。要求提交时先验证并提交本次改动。明确要求随下次发布时按第 4.2 节登记。不构建、不上线。 |
| “上线”“发布”“提交推送上线”“把这次修复发布到生产” | 默认提交并推送应用仓库的开发和发布两个分支，按第 1.1 节和第 4 章核验远端。任一推送失败即暂停上线。通过后完成预检、构建、上传镜像、审阅计划、灰度、验收、回滚准备和受控清理。执行者逐级审阅，通过后继续，不重复索要确认。 |
| “只构建”“只检查”“暂时不要动生产环境” | 仅执行明确授权的部分。禁止接触生产时连只读检查也不做。讨论下次如何上线或更新文档不触发发布。 |

2026-12-26 的控制器升级记录（基础设施仓库本地留档 `artifacts/sub2api/controller-exact-2a4f21efe2cf/production-20261226T100308Z/report.md`）确认 `2a4f21efe2cf88b563f35948e95d6e6a1aaeec17` 安装后即时、延迟及清理后验收通过，应用未重发。该记录只证明当次安装。每次发布须重新发现实际安装、运行状态、路由和回滚资产。历史 R1 验收见基础设施仓库 `docs/runbooks/20-sub2api-release-optimization-validation.md`，命令和证据结构以匹配版本的 `20-sub2api-manual-deployment.md`、`20-sub2api-release-evidence.md` 为准。

## 生产真实请求验收分工

自 2026-11-29 起，用户自行决定何时发起真实模型请求并验收文本、图片和编辑结果。发布执行者使用现有自然流量、脱敏错误窗口、健康直连、有效路由和回滚状态完成技术发布。执行者无需索取业务 API Key、代发计费探针或等待用户提供验收回执。用户有明确反馈时照实记录，未反馈时标记“真实业务由用户自行验收”。用户报告异常时按本次 release ID 排查。

每级晋级仍须满足已安装控制器的观察时长、样本、Responses 终态覆盖、迁移、运行时及回滚门禁。自然样本不足时延长被动观察，覆盖不足或结果未知时如实报告。

## 0. 先确定任务模式

先按用户当前限制确定范围，再选择任务模式。首次完整上线原生 WS 跨账号恢复时，“上线”包含第 7.0 节限定的控制器升级和第 6.1 节两轮灰度。其他控制器变更、首次接管和数据库迁移仍需单独授权。

### A. 从开发分支集成发布（默认）

明确要求应用上线且未要求官方升级时，默认使用此模式。“提交、构建、上传、上线”“把这个修复蓝绿发布”等都包含两个分支的 Git 提交和推送，无需另行点名。本文的“推送”指 Git 源码推送，“上传镜像”指将构建产物传至 `sys1`。

- 在 `develop` 验证、提交并推送到 `fork/develop`，核验通过后只读核实 text、image 基线。按第 4 章将已批准的范围集成到对应版本的发布分支，复验并推送到 `fork` 同名分支。仅集成本次获准内容。
- 不切换官方 tag，不新建 release 分支或工作区，不 merge 官方 `main`，不重放历史补丁。
- 从干净的发布工作区在 Mac 构建已验证的精确发布提交，把镜像产物直接上传到 `sys1`，然后蓝绿发布。完成验收和收尾后回到 `develop`。
- 第 5 章“官方版本升级”不适用。

### B. 官方版本升级

只有用户明确要求“升级到官方 vX.Y.Z”“同步官方新版本”等，才使用第 5 章。

- 从目标官方 release tag 建立新的干净 release 分支。
- 逐项核对当前定制是否仍需要，再移植最小差异。
- 完成升级后，仍然使用本手册的通用测试、构建和蓝绿发布门禁。

### C. 只读检查

用户只要求查看状态、日志或数据时，不构建、不上传、不切流、不修改线上配置。直接读取原始 state、安装清单、运行状态和有效配置，避免调用可能重建 complete 基线的 `status`。

## 1. 环境身份与范围

仓库必须从当前任务上下文动态确认，禁止跳转到历史日期目录：

```bash
export GIT_NO_LAZY_FETCH=1
repo_root=$(git rev-parse --show-toplevel)
cd "$repo_root"
git worktree list --porcelain
git status --short --branch --untracked-files=all
git diff --cached --stat
git rev-parse HEAD
git cat-file -e "$(git rev-parse HEAD)^{commit}"
git archive --format=tar HEAD >/dev/null
```

从当前仓库登记的工作区中确认 `develop` 和目标发布分支所在位置，分别核对 Git 根目录、共用 Git 目录、分支、提交、暂存区和未跟踪文件。目标分支已在另一工作区检出时直接使用该工作区，禁止强制重复检出。只有在当前工作区干净、目标分支空闲且不会覆盖本地文件时才切换。其他工作区有改动时原地保留，不自动暂存、清理或搬运。

主工作区用于 `develop`。进入发布工作区后重新设置 `repo_root` 并复核上述命令。应用源码上线只从完成以下核验的精确发布提交构建。

### 1.1 源码推送与上线前核验

**应用源码上线必须依次推送并核验两个分支。** 在 Mac 上操作应用仓库，默认远端为 `fork`。单独同步源码时按用户指定目标执行，未指定时只同步 `develop`。应用授权不扩展到基础设施仓库。

| 顺序 | 本地分支 | 远端目标 | 必须核对的完整 SHA |
| --- | --- | --- | --- |
| 1 | `develop` | `fork/develop` | 验证并提交本次改动后记录的 `develop_sha` |
| 2 | `release/vX.Y.Z-kkai` | `fork/release/vX.Y.Z-kkai` | 对应版本集成并复验后记录的 `verified_sha`，也是镜像构建提交 |

两个 SHA 分别核对，选取提交后可以不同。已有符合要求的提交时复用，不做空提交。每个分支分别执行以下三步。

1. 核实本地分支、核定的完整 SHA、远端推送地址和跟踪设置。目标缺失或冲突且无法自行核实时暂停询问。所有代码托管网络访问必须走本机 Clash HTTP 代理 `http://127.0.0.1:7897`。先检查端口，再同时设置 Git `http.proxy` 与 `HTTP_PROXY`、`HTTPS_PROXY`、`ALL_PROXY`，清除冲突的 `NO_PROXY`。禁止直连回退。
2. 将 `push_url` 设为已核实的推送地址，`branch` 设为实际分支名，`sha` 设为对应的核定完整 SHA。用 `git ls-remote --refs "$push_url" "refs/heads/$branch"` 查询同名分支。区分查询失败与确认分支尚不存在。审查远端到核定提交的完整待推送历史，首次推送也要审查祖先提交。遇到未授权改动或非快进更新就暂停，禁止强推、推送全部分支或直接用开发分支覆盖发布分支。
3. 确认本地分支仍指向核定提交。远端已一致时记录“已同步”，否则用 `git push fork "${sha}:refs/heads/${branch}"` 推送该精确提交。推送后重新查询实际目标并逐字比对。缓存的远端跟踪分支、`git status` 或推送命令的退出码都不能代替远端核验。

**两个分支均通过后**，在构建或复用制品前重新核对两个本地分支和两个实际远端分支与表中各自 SHA 一致。记录分支、核定 SHA、远端实测 SHA、推送结果和核验时间，不记录凭据。

**任一推送失败、代理不可用、核验失败、结果不明或提交漂移，立即暂停上线。** 开发分支未通过不得开始日常发布集成。两个分支未全部通过不得构建、复用制品、上传镜像、部署候选或切流。保留已成功的推送和本地工作，报告阻塞分支、原因和已完成步骤。先查明远端实际状态，解决后从阻塞处继续，重新核验两分支。提交变化须重新审查、验证并同步，禁止盲重试或重置已推送的分支。

回滚、纯配置调整或原样重部署已同步的历史版本无需新提交或推进分支。历史重部署须核实原发布记录、已同步的源码 SHA 与制品一致，不回退远端分支。新源码上线复用现有制品仍须通过上述核验。仅开发、仅本地提交、只构建、只读检查或改文档不自动触发推送。

生产服务器使用 SSH 稳定别名 `sys1`，连接后的预期主机名为 `ovh-sys1-prod`。`sys3` 是灾备，除非用户明确要求，不得作为常规发布目标。

工作区可能包含用户修改或历史发布制品。除第 11 章按当前四槽和发布记录核实的 Sub2API 旧制品清理外，禁止清理、覆盖或回滚不属于本次任务的内容。

### 1.2 唯一生产入口

本手册是 KKAI Sub2API 生产发布的唯一流程。应用仓库中的 `deploy/`、`deploy/README.md`、`deploy/docker-deploy.sh` 和 `deploy/build_image.sh` 是上游通用或本地开发资料，不代表 KKAI 生产拓扑。

应用仓库 `.codex/` 下带固定版本号的 transform、cutover、observe 和 rollback 脚本是某一次历史发布的证据，包含当时的版本、颜色、镜像哈希、router 路径和 inode。禁止复制、改名或复用它们发新版本；尤其不得复用其中硬编码 `release_scope=both` 的脚本。

基础设施仓库的 `playbooks/apps.yml` 维护初始拓扑、开机和恢复能力，不代替本章第 7 节的生产蓝绿流程。普通应用发布不得为了省步骤改走整栈 Ansible/systemd reconcile。

日常发布的唯一可执行入口是基础设施仓库中的 `scripts/production/kkai-sub2api-release`。它负责 Mac 归档构建、唯一临时路径上传，并调用 `sys1` 上 root-owned 的 `/usr/local/sbin/kkai-sub2api-release` 控制器。禁止绕过控制器手工拼 Compose target 数组或直接改 router。

## 2. 通用发布契约

以下规则适用于所有生产发布：

1. 镜像只能在用户 Mac 上构建，生产服务器不得构建 KKAI 镜像。
2. 镜像标签必须唯一且不可变，并包含版本和提交短 SHA。禁止使用 `latest` 或将旧标签赋给新镜像。受审的 `ws-handoff` 原样复用首轮制品及其标签。
3. 每次由控制器从 app-router 的有效配置发现当前 active 槽，文本和图片颜色必须分别发现，禁止使用旧对话、旧 RUNBOOK 或旧 manifest 中的颜色。
4. 只替换本次发布范围内的 inactive 槽；当前 active 槽不得重启。
5. 切流前，候选必须健康、版本正确、直连成功且无启动错误。
6. 切流后保留旧 active 槽作为即时回滚；不得在同一次发布中覆盖 active 和 rollback。
7. app-router 的实际挂载配置由控制器通过 `docker inspect` 获取。控制器保持该文件 inode 不变，先备份、再语法检查、再热重载，并确认 OpenResty worker 代际已经变化。
8. 禁止绕过控制器修改 router，也禁止为了切流重建 `kkai-app-router`，除非另行获得明确的中断授权和 break-glass 方案。
9. Redis、PostgreSQL、CPA、NewAPI 和其他服务不在 Sub2API 热修复的隐含授权范围内。
10. 最终 Sub2API 镜像没有 `curl`；容器健康检查使用 `wget`。
11. 生产候选必须从准确的 10% 请求流量开始灰度，禁止从 0% 直接切到 50% 或 100%。固定晋级顺序为 `10% -> 50% -> 100% -> complete`，每级至少观察 2 分钟。已确认回归执行本次 release ID 的控制器 rollback；采集失败、低流量、证据迟到或未知原因先暂停晋级并调查，不能把证据不足当成功，也不因无关错误机械回滚。

## 3. 发布范围与部署目标

构建前必须声明 `release_scope` 和一句 `scope_reason`。`release_scope` 没有默认值，只能是：

- `text`：变更只会在文本角色执行，或只影响文本入口。只替换 inactive 文本槽，只允许文本 upstream 变化。
- `image`：变更只会在图片角色执行，或只影响图片入口。只替换 inactive 图片槽，只允许图片和 account-test upstream 一致变化。
- `both`：变更会在两个生产角色实际执行，或新旧角色并存时会产生不兼容的配置、初始化或数据契约。分别替换 inactive 文本槽和 inactive 图片槽。

缺少 scope、scope 非法或没有影响理由时立即停止；`both` 不是兜底值。共享仓库、共享二进制、使用同一个新镜像、改到共享 package 或存在兼容的 additive migration，本身都不构成 `both`。只在 text 角色启用的 worker 即使代码位于共享 package 中，仍然属于 `text`。

读取有效 router 和当前 Compose 后自动生成唯一部署目标：

| scope | `target_services` | `allowed_router_upstreams` |
| --- | --- | --- |
| `text` | `sub2api-<text inactive color>` | `text` |
| `image` | `sub2api-image-<image inactive color>` | `image`、`account-test` |
| `both` | 上述两个服务，颜色分别独立发现 | `text`、`image`、`account-test` |

发布制品必须明确区分以下四个集合：

- `target_services`：本次唯一允许 Compose 替换的 inactive candidate。
- `rollback_services`：本次受影响角色的旧 active；staging 和切流期间容器不能重建，但最终 Compose 中必须进入 `profiles: [rollback]`。
- `runtime_protected_services`：当前完整 service 集合减去 targets；部署前后运行容器身份必须不变。
- `compose_immutable_services`：完整集合减去 targets、rollback services 和 `app-router`；当前与最终规范化 Compose 对象必须全等。
- `compose_transition_services`：rollback services 和 `app-router`；只允许控制器定义的 profile/runtime label 和对应 `depends_on` key 转换。

最终 Compose 必须从带 `--profile '*'` 的当前完整模型深拷贝生成。affected candidate 从同角色当前 active 定义克隆，再修改 candidate slot、image、release identity 并去掉 profile。受管 WS 候选另按计划设置 `KKAI_WS_ROUTE_MODE` 和 `com.kkai.ws-route-protocol=1`。旧 active 只进入 rollback profile/runtime，`app-router.depends_on` 只把对应旧 active key 换成 candidate key。未受影响角色的 active 和 inactive 两个 service、router mount/image/labels、其他 services 及顶层 networks/secrets/configs/volumes 必须完全不变。候选完整模型必须与这份确定性 expected model结构相等。

工具把上述集合、`release_scope`、`scope_reason`、`allowed_router_upstreams`、变更前后完整 text/image topology 和各自 `role_release_identities` 写入 `release-manifest.yml`。操作员只声明一次 scope 和原因，不手填颜色，也不得追加服务。

text 和 image 的 `com.kkai.release` 必须分别跟随各自不可变镜像身份，不能都使用全局 release 目录名或基础设施 commit。范围外角色的镜像身份不变时，其 service 定义和 release label 也必须不变。

### 3.1 通用迁移门禁

日常发布和官方升级都必须在启动 candidate 前检查 migration。正式镜像必须支持只读 `-migration-contract`，列出 exact binary 的 migration filename、checksum 和明确兼容的历史数据库 checksum。控制器将它与生产 `schema_migrations` 逐项比较：已应用文件缺失、未知 checksum 或存在任何 pending migration 都立即停止。

普通控制器只支持“无 pending migration”的快速发布。带 migration 的版本必须另行获得迁移授权，制定旧 active/rollback 兼容、备份和回滚方案；不得把 scope 改成 `both` 绕过。

## 4. 日常开发与发布集成

### 4.1 提交前与发布集成后的定向验证

```bash
git status --short --branch
git diff --check
git diff --stat
git rev-parse HEAD
```

- 在 `develop` 识别用户已有改动，只暂存本次任务涉及的内容。混合文件按改动块分开，复核 `git diff --cached`。只改文档时审阅差异、链接和命令，不探测生产、不构建。
- 开发验证和发布复验均按本次差异选择最小有效用例集。先覆盖改动行为、原故障及关键边界。涉及共享调度、审计、failover、HTTP/WS 或跨模块契约时，按实际调用链补测受影响入口和兼容路径。前端优先指定相关测试文件，按风险补类型检查或构建。
- Go 测试逐个指定包、适用的构建标签和完整测试名。对 `internal/service` 必须用锚定的 `-run` 精确选择，避免用 `OpenAI`、`WS` 等宽泛关键词。先从测试源码确认名称和子用例，范围不确定时用 `-list` 核对顶层匹配。大型表驱动测试或套件继续限定相关子用例。
- 默认每条 Go 测试用 `-timeout=90s`，执行器另设 120 秒总时限覆盖编译和链接。超时先区分编译、初始化和用例耗时，缩小范围或排查阻塞，不自动延长、重跑整包或拆批跑完全量。用 `-v` 或 `-json` 确认目标实际执行，零命中、仅跳过、失败或超时均不能作为通过证据。必要覆盖不足时补定向用例，未解决前暂停相应发布步骤。
- **普通上线不授权大范围测试。** 未另获授权，不跑 `service` 整包、全量套件、跨包递归测试或预计超过五分钟的检查。包括不带有效筛选的 `go test ./internal/service`、`go test ./...`、`make test`、`make test-backend` 和后端 `make test-unit`、`make test-integration`。确需扩大到上述范围时，先说明覆盖缺口、命令、预计耗时并征得同意。
- 禁止为了让测试通过而删除仍然有效的测试。只有确认测试验证的是已经废弃的行为时，才能连同替代覆盖一起移除。

例如在 `backend/` 下只验证中断后继续会话的场景。其他改动按实际行为替换包名、标签和用例名。

```bash
go test -tags=unit -timeout=90s -v -run '^TestWSReconnectInterruptedTurn$/^continued$' ./internal/service
```

记录目标、实际运行结果与未覆盖风险。相同输入和环境已有有效结果时不重复跑。此规则仅约束本地测试范围，保留发布集成复验、构建、灰度、验收及回滚检查。

### 4.2 选择本次发布范围

#### 跨对话待发布

用户明确要求“等其他对话一起上线”“随下次发布”等时，按第 1.1 节推送并核验 `fork/develop` 后，在本机 `~/Documents/Codex/runbooks/pending-releases/sub2api/` 按完整开发 SHA 各写一份 `<SHA>.md`，缺目录则创建。记录状态、功能、预期影响角色、用户授权依据、依赖与限制、验证结果、远端分支及核验 SHA 和时间。只记录本次获准的提交，核对已有记录再更新，保留并行工作。回读确认并报告登记结果。单独推送不预授权发布，登记本身不触发集成或上线。

任何对话收到应用源码上线指令时，即使本对话没有新提交，也要重读本项目清单。普通“上线”“统一上线”默认带上所有同项目、已明确获准且验证通过的待发布项，无需用户逐条重述。指定功能、角色或版本时严格限于指定范围。暂缓、未完成、授权不明的项不纳入。逐项列明纳入、已交付或留待后续及原因。记录中的预期角色不能代替第 3 章的实际影响判断。

#### 日常发布集成

只开发或只同步源码时不执行发布集成。普通应用上线时，先在 `develop` 按第 4.1 节验证并提交本次改动，记录完整 `develop_sha`。按第 1.1 节推送到 `fork/develop` 并核验，成功后执行以下步骤。

1. 按第 7.0 节先只读核对生效路由、运行镜像与二进制源码 SHA，分别确认 text 和 image，核实 account-test 跟随 image。结合本地提交历史确认对应发布分支和集成前 SHA。禁止按最高版本号、当前目录、旧记录或远端跟踪分支猜测生产基线。
2. 以目标发布分支集成前完整 SHA 为 `release_base`，即使清单为空也用 `git log --reverse --topo-order --format='%H %s' "$release_base..$develop_sha"` 列出开发侧全部差异提交，用 `git cherry -v "$release_base" "$develop_sha"` 辅助辨认等效补丁。逐项核对清单、开发历史、合并和选取来源、后续修正或撤销、依赖及完整 diff。漏登的旧项有明确授权依据时补登记，不能从已推送推断待发布。
   对照两个角色的实际版本，核查已集成但未交付的内容，避免重复选取或遗漏另一角色。两角色版本不同时，分别说明兼容性和范围外角色保持不变的依据。已有未发布内容也必须在授权范围内。基线冲突、版本倒退、依赖不全、无法隔离越界内容或将漏发应带项时停止并查明。
3. 在干净的目标发布工作区集成。只有全部新增内容均已验证且获准发布时才合并核定的精确提交。部分发布时，按依赖顺序用 `git cherry-pick -x <sha>` 选取独立提交。混合改动先在开发侧拆分并验证，不能直接合入。发生冲突或基线漂移时保留现场并停止。
4. 审阅集成结果相对发布起点及两个运行版本的完整差异，按第 3 章确定范围，在发布工作区按第 4.1 节定向复验受影响路径和兼容性，重点覆盖集成后新增的差异。需要修复时回到开发侧处理。紧急修复也要验证能独立应用于实际发布基线，不带入未完成功能。
5. 记录实际 `release_branch` 和复验通过的完整发布提交 `verified_sha`。按第 1.1 节推送该提交到 `fork` 同名发布分支并核验。

### 4.3 核验两个远端分支与构建提交

构建或复用前重读第 4.2 节清单，逐项确认应发改动在最终源码中生效且没有夹带越界内容。范围变动重新核定、复验并同步。已启动的发布事务保持原坐标，新登记项留待下次。

按第 1.1 节复查 `fork/develop` 等于 `develop_sha`、`fork/<release_branch>` 等于 `verified_sha`，并确认两个本地分支仍与各自远端一致。任一项失败即暂停上线。随后在发布工作区执行以下检查。变量使用前面记录的分支名和完整 SHA，禁止用检查时读到的 HEAD 反填。

```bash
export GIT_NO_LAZY_FETCH=1
repo_root=$(git rev-parse --show-toplevel) || exit 1
branch=$(git branch --show-current) || exit 1
test "$branch" = "${release_branch:?填写已核实的发布分支名}" || exit 1
[[ "$branch" =~ ^release/v[0-9]+[.][0-9]+[.][0-9]+-kkai$ ]] || exit 1
worktree_state=$(git status --porcelain=v1 --untracked-files=all) || exit 1
test -z "$worktree_state" || exit 1
commit=$(git rev-parse HEAD) || exit 1
test "$commit" = "${verified_sha:?填写已复验的完整发布提交号}" || exit 1
git cat-file -e "${commit}^{commit}" || exit 1
git archive --format=tar "$commit" >/dev/null || exit 1
```

任一检查失败即停止。`preview` 和 `build` 都要求发布工作区干净，输出的提交必须等于远端已核验的 `verified_sha`。发现无关改动时保留现场，禁止自动清理、暂存他人修改或切换分支。

## 5. 官方版本升级（仅模式 B）

### 5.1 使用本地 tag 建分支

只在明确要求官方升级时执行。在已核实的干净工作区操作，先确认目标发布分支不存在，保留旧发布分支和所有未完成工作。已存在的目标应先查清进度，禁止重建或覆盖。不要从未完成的 `develop` 分支头建立新版本。

```bash
export GIT_NO_LAZY_FETCH=1
git status --short --branch
git show-ref --verify "refs/tags/<official-tag>"
git cat-file -e "<official-tag>^{commit}"
git switch -c "release/<official-version>-kkai" "<official-tag>"
```

官方升级只使用当前 checkout 中已经存在的本地 tag/object。目标对象缺失时，报告“本地官方源码对象缺失”，不要自动访问代码托管站点。用户可以另行提供本地源码归档，或明确发起独立的代码托管同步任务。只有用户明确接受开发版并点名一个已经存在的本地 ref 时，才允许基于该本地 ref。

### 5.2 重新审计定制

从上游标签起步时，记录已核实的原项目提交，从已审阅的项目版本移植根目录 `AGENTS.md` 和 `deploy/KKAI_DEPLOYMENT.md`，对照 `develop` 与本机共用手册，避免恢复旧分支规则。保留上游已有的有效规则，确认相对链接可用，并用 `git ls-files --error-unmatch AGENTS.md deploy/KKAI_DEPLOYMENT.md` 确认两者均被跟踪。若上游忽略了根规则，仅对该文件使用 `git add -f -- AGENTS.md`。更新发布流程时同步维护项目手册和本机共用手册。

Runbook 不维护永久有效的补丁提交号。升级时必须以“当前生产源码分支相对其官方基准 tag 的提交和实际代码差异”为输入，逐项判断：

1. 官方已完整实现：退休本地补丁。
2. 官方完全未实现：移植仍需要的最小补丁及测试。
3. 官方部分实现或结构变化：人工重做最小差异，禁止机械解决冲突。

不得从历史文档盲目 cherry-pick 固定提交。

### 5.3 迁移与兼容性

除第 3.1 节的通用机器门禁外，官方升级还必须检查 release notes、Dockerfile、环境变量、健康检查、Redis/PostgreSQL 兼容性和资源目录变化。

- 没有数据库迁移时，不执行高 I/O 全量 dump。
- 存在迁移时，先制定备份、迁移和回滚方案；数据库兼容性未确认前不得切流。

获准升级并上线时，把第 4.2 节中范围内的待发布项一并纳入第 5.2 节审计。核对官方实现和依赖后按需移植，避免把开发分支整体合入新版本。

升级集成后按第 4.1 节的测试要求复验，对照原生产版本审查完整差异。仅准备升级不推送。获准上线时同样执行第 1.1 节，先推送并核验已验证的 `develop`，再推送并核验从官方 tag 集成的新发布分支，按第 4.3 节确认构建提交后进入后续交付。

## 6. Mac 生产镜像构建

仅修改文本入口的上游响应头等待时间时，不重新构建相同源码的镜像。先确认已安装版本支持配置发布，再使用该基础设施版本的 `plan-config`、`stage-config`；控制器必须核对当前 active 文本镜像身份、容器环境、二进制版本和迁移契约，并且只替换 inactive 文本槽。具体命令以同一基础设施提交的 `docs/runbooks/20-sub2api-manual-deployment.md` 为准。后续仍执行第 7.4 节完整灰度、被动流量观察和回滚门禁。

应用源码上线进入构建或复用制品前，须已通过第 4.3 节。第 1.1 节所列的原样历史重部署按原发布证据核验。以下镜像构建流程适用于应用源码变更。同一发布的制品在提交、范围、request、镜像和归档摘要完全匹配后可复用，传输中断时先核查已有制品。

在 Mac 核实匹配的基础设施仓库绝对路径 `INFRA_ROOT` 后，先按下方示例定义入口并建立独立私有证据目录，再做第 7.0 节预检。配置发布也要创建该目录，保留已核实的原制品 `request.json` 和 `plan-config` 输出 `reviewed-plan.json`。以下示例分步执行，任一失败立即停止。沿用同一会话的 `R` 和 `DIR`，禁止覆盖既有证据。

```bash
umask 077
: "${INFRA_ROOT:?Set the verified absolute infrastructure path}"
R="$INFRA_ROOT/scripts/production/kkai-sub2api-release"
mkdir -p "$INFRA_ROOT/artifacts/sub2api"
DIR=$(mktemp -d "$INFRA_ROOT/artifacts/sub2api/operator.XXXXXXXX")
export KKAI_SUB2API_TIMINGS="$DIR/timings.jsonl"
```

Docker 专用代理：`http://host.docker.internal:7897`。

使用 `kkai-mirror-builder`。仓库中的 `deploy/build_image.sh` 只适合本地开发：它使用 mutable `latest`，且不固定生产所需的 builder、平台、`VERSION` 和 `COMMIT`，禁止用于生产发布。

先执行同参数的 `preview`，仅检查本地工作树、分支、完整 SHA、版本、scope 与理由，不启动 Docker 或 SSH。二者都拒绝明确的 release 分支版本号与输入版本号冲突。将结果与本次发现的 text、image 逐角色基线比对，倒退、非预期工作树或无法解释的差异须先核实，不自动切换分支。明确后台任务是否会写入。涉及共享队列时记录各版本的领取、在途、提交、拒绝和补偿，写入无法对账时暂停。0% 候选进程已运行，流量比例不约束后台写入，回切后不得盲目重放。

使用基础设施仓库的统一入口。它先用 `git archive` 把精确本地 commit 解到新的临时目录，再把该目录作为 Docker context；不会从含有未提交文件的工作树 `.` 构建：

```bash
RELEASE_SCOPE='<text|image|both>'
SCOPE_REASON='<one-sentence impact reason>'
BASE='<release-version>'
args=(--app-dir "$repo_root" --version "$BASE" --scope "$RELEASE_SCOPE" --reason "$SCOPE_REASON")
"$R" preview "${args[@]}"
# 将预览与本次工作区和线上双角色基线比对，通过后再执行下一条。
"$R" build "${args[@]}"
```

命令固定 builder、proxy、platform、VERSION 和 COMMIT，拒绝已有本地 tag，并在基础设施仓库被忽略的 `artifacts/sub2api/` 下输出唯一 Docker archive 和严格 JSON request。后续默认 `plan-stage`（或受支持的分步 `plan`、`stage`）使用命令打印的 `REQUEST` 与 `ARCHIVE` 路径。

构建后必须验证：

- 架构为 `linux/amd64`。
- 镜像 ID、大小和不可变标签可读取。
- `/app/sub2api -version` 中的版本和完整 commit 与本次 HEAD 一致。
- 本地镜像标签、release manifest 和稍后服务器加载的标签完全一致。
- 归档的定价 JSON 可解析，镜像内运行用户能读取同一资源，SHA-256 一致。保存构建输出的原始 `REQUEST` 和 `ARCHIVE`，将核实的 request 原样保存为 `$DIR/request.json`。

### 6.1 首次启用共享会话回执协议

协议名、发布模式和环境变量沿用旧名。HTTP Responses 用这套协议校验原账号、在途请求和工具回执，原生 WS 已移除这次新增的跨账号重连逻辑。

带 `com.kkai.ws-route-protocol=1` 的镜像需要匹配的 Mac 入口和控制器的 `ws-route-handoff-v1` 能力。首次交接涉及两个角色共享的会话写入，须在构建前按第 7.0 节核实 `both` 和控制器。范围受限时暂停，不自行扩大。

兼容轮强制禁止跨账号恢复。正式轮启动时按非空环境变量 `GATEWAY_OPENAI_WS_NATIVE_RECONNECT_ENABLED`、配置 `gateway.openai_ws.native_reconnect_enabled`、默认 `true` 的顺序取值。切流前核对并记录两角色有效值，冲突先查明，保留明确的关闭设置，不能只凭 `native` 报告已启用。紧急关闭可设环境变量为 `false`，需受控更新实例才生效。现有 `plan-config` 不支持这个开关，禁止手改运行容器或强断旧连接。

1. 用同一份程序完成两轮独立灰度。首轮计划应为 `ws_route_mode=compat`，允许原账号继续写入，禁止跨账号。按第 7–11 章执行，核对旧连接、在途任务和后台写入，保留原始归档。确认即时、延迟、错误窗口、回滚及清理后验收通过。兼容轮成功只代表交接进行到一半。
2. 完整上线授权下，发布执行者在首轮验收后直接接续，无需用户手动操作。复核第 7.0 节，在原会话保留首轮 `DIR` 与原始 `ARCHIVE`，执行下列命令。审阅新计划，确认 `native`、首轮 ID、同一镜像、相反槽位和兼容版回滚目标，按第 7.2 节输入本轮摘要。

```bash
NEXT_DIR="$(mktemp -d "${DIR}.handoff.XXXXXXXX")/native" || exit 1
"$R" ws-handoff --dir "$DIR" --archive "$ARCHIVE" --output-dir "$NEXT_DIR"
```

3. 交接时控制器在锁内检查两目标槽的 8080 端口与容器身份。两次采样间隔 3 秒，最长等待约 120 秒。端口静默不能证明后台清算完成。超时、身份变化、证据不足或结果未知时保留现场，核查锁、原始 state、manifest 和计划。确认未 stage 才可换全新目录重新审阅，已 stage 则按原第二轮目录和 ID 续办。禁止强断连接、盲目重发或跳过验收。
4. 第二轮确认 `staged_0` 后改用 `DIR="$NEXT_DIR"`、`export KKAI_SUB2API_TIMINGS="$DIR/timings.jsonl"`、新 request 和新 release ID。重新按第 7.3–11 章验收、逐级晋级及收尾。两轮都由执行者分别审阅 10%、50%、100% 和 complete，禁止自动批准。第二轮回滚先恢复兼容版路由，再等待仍在运行的候选排空。回滚后重新核实并走兼容轮。已完成交接的后续正常版本只需一轮。

## 7. 蓝绿发布

### 7.0 每次普通发布的预检（构建前）

第 4.2 节选择分支时仅做基线发现所需的只读检查，不执行可能重建基线的 `status`。应用源码上线须先通过第 4.3 节，才可进入以下完整预检和控制器变更步骤。

1. 确认 `sys1` 主机身份和本地 wrapper 对应的受审版本。先留存脱敏的原始 state、锁、安装清单、四槽及保护服务、有效路由、router 挂载与 inode、`apps-current` 和回滚资产。核对控制器及接管工具的 current、previous、两个入口和配置链接。安装中断或不一致先按第 7.1 节核实。确认安装完整后再执行 `"$R" self-test` 和 `"$R" status`（`R` 见第 6 章）。后者可能重建已完成状态的基线。未完成事务先按原 release ID 查明或恢复，不开始新发布。
2. 对照实际安装身份、清单摘要与固定观察契约，确认 `self-test` 返回 `ok` 并包含下列能力。缺失、漂移或不兼容时停止新发布，禁止静默改用旧流程、重装控制器或绕过检查。
   - 计划与上传适用 `operator-reviewed-v1`、`reviewed-plan-sha256`、`single-upload-plan-stage`、`release-timing`。
   - 候选与阶段验收适用 `candidate-pricing-check`、`strict-v1-coverage`、`phase-snapshot`。
   - 异常与收尾适用 `rollback-unhealthy-candidate`、`explicit-image-sample-waiver`、`reviewed-image-cleanup`。能力存在不等于用户授权豁免。
3. 从 OpenResty 生效配置分别核对 text/image 基线与 account-test 跟随关系，核对直连、迁移、后台写入及旧槽可回滚。发现非预期降级或证据缺口时暂停。旧 complete 的 `controller_identity` 可与新安装不同，保留原证据，不强取新快照，不为验证而重发应用。新 stage 到收尾必须匹配同一安装。
4. 对含原生 WS 路由协议 v1 的发布，在第 4 章核定范围和提交后、构建前执行下方检查。全部通过后按第 6 章构建，再从第 7.2 节开始。

#### 首次 WS 交接的控制器检查

- 已核实的兼容控制器具备 `ws-route-handoff-v1` 时跳过安装，禁止降级。若上次安装中断或缺少验收，先按原记录核实并补齐，禁止重复安装。两角色已为 `native` 时只走普通单轮灰度。
- 缺少该能力时，只有本次完整应用上线、两个角色均未启用协议、范围为 `both` 且基线健康、原事务 `complete` 才可升级。用户限制、仅配置发布、已有交接记录与现场矛盾或版本不符时暂停。只读核对和第 4 章的基线发现不触发安装。
- 按基础设施手册 `20-sub2api-manual-deployment.md` 的 **One-time WS controller upgrade** 核对限定的旧版和目标文件摘要。本次授权包含验证并在原基础设施工作区本地提交这次 WS 交接所需的独立改动，复用已有精确提交，不夹带其他工作，不同步源码。用干净提交完成正式离线升级及恢复演练。
- 按第 7.1 节在独立窗口安装和验收，留存升级前后身份、演练、回退准备、即时、延迟和清理后证据。失败、结果不明或已退回旧版时停止应用发布。仅新版全部 13 项能力和验收通过后关闭该窗口，重新执行第 7.0 节并比对双角色基线，继续构建和第 6.1 节的两轮交付，无需用户再次确认。控制器和应用结果分别报告。

### 7.1 独立控制器升级和首次接管

`sys1` 必须从准确、干净、root-owned 的基础设施 checkout 安装对应版本控制器，并通过 `sudo -n /usr/local/sbin/kkai-sub2api-release self-test`。安装器从该 checkout 的精确 commit 做 `git archive`，写入按 infra SHA 命名的不可变目录，完整校验后持有全局发布锁原子切换 `/opt/kkai-sub2api-release/current`，并保留 `previous`。控制器操作与应用发布分开执行。除第 7.0 节限定的升级外，须另有明确授权。

已接管环境升级不重复 legacy adoption。安装前取得新鲜只读证据：实际 installed infra 身份/self-test、state、四槽及保护服务、router container/mount/device/inode/hash/有效 upstream 和 `apps-current`。必须先用原控制器完成或恢复未完成 release；安装器在原全局锁内再次检查，已有 state 必须为 regular、有效 JSON 且 `phase=complete`，关闭预检与安装之间的竞态。安装器只允许已核验 manifest 的 approved e459 未标记基线或相同 R1 契约升级，拒绝未知/v2 state 的降级；未标记 historical complete 仅保留 status/rebaseline 和获准 rollback，不伪造 R1 marker 或允许新晋级。用本地精确 commit 的离线 bundle 直传和新 root-owned checkout 安装后，核对实际 observation contract、installed identity 与第 7.0 节列出的能力，且容器 ID/image/started/restart/OOM、router 内容/有效路由及坐标、`apps-current` 和数据库均未改变；保留 `previous` 和校验清单。不得为升级 controller 重发应用。

控制器升级前按同版本 `docs/runbooks/20-sub2api-manual-deployment.md` 的 Offline controller rehearsal 和 Controller recovery 两节准备。先核实旧版与恢复版，再从干净候选提交执行 `bash scripts/tests/rehearse_sub2api_controller.sh "$BASE_SHA" "$RECOVERY_SHA"`。两个包的 `synthetic` 均为 false 且与预定提交一致才算正式版本演练。临时演练包不得上线。本次 WS 基线已有修正安装器，按基础设施手册复用该提交恢复。只有会改写共享锁目录权限或截断锁文件的历史安装器才需另备仅修正安装器的兼容恢复版本。

安装命令失败不能证明未切换。冻结发布，先看锁、原始 state、两套工具 current/previous、命令入口、配置链接及清单，再判断原版仍在、部分切换或新版已生效。查明前禁止执行 `status` 或按能力跳过。原版完整则保留原版并排查。部分切换仅在身份全明、原事务仍为 complete、无插入发布且可安全续完时用原 SHA 和原安装器续装。新版已完整生效则补齐验收。验收失败时仅在上述状态和恢复资产均核实后按 Controller recovery 回退工具，保留被替换版本，重新完成即时、延迟复核和错误审阅。禁止手改链接、用应用 rollback 回退工具或执行 legacy adoption。

已接管环境的入口或链接缺失按安装故障处理。只有确认从未接管且有效 Router 仍为历史 `split_clients + map` 格式时，才按独立授权执行首次接管。证据不明时停止应用构建、stage 和切流，不得退回无服务目标的全量 Compose 发布。

一次性接管必须遵守以下顺序：

1. 先确认生产维护窗口；窗口前不得向 `sys1` 上传、安装或修改任何文件。
2. 在 Mac 从准确、干净的基础设施 commit 创建并校验离线 Git bundle，直接上传到 `sys1`，再创建新的 root-owned detached checkout。全程禁止访问代码托管网络，也不得覆盖或复用历史 checkout。
3. 从该 checkout 运行 `scripts/production/install-sub2api-release-controller.sh --source-dir <checkout>`。安装器必须把 controller 和 legacy adopter 安装到各自按 infra SHA 命名的 root-owned immutable 目录；安装本身不得执行 Compose、切 Router、daemon-reload 或任何 service/container lifecycle。
4. 只从已安装的 `/usr/local/sbin/kkai-sub2api-adopt-legacy` 运行 `plan`。人工核对 JSON 中的 text/image active 颜色、image/account-test 同色、四槽容器快照、Router 容器和 mount/device/inode、`apps-current` 及 systemd 单元坐标。
5. 只有 plan 状态为 `adoption-required` 且所有坐标符合当次只读证据时，才以 `apply --confirm <plan_sha256>` 执行。apply 必须在全局锁内重新发现并匹配同一个 64 位计划哈希；源码 checkout 入口不得执行 apply。
6. 接管只允许把现有 Router inode 原位改成等价 direct 配置并 HUP 现有 Router、发布规范化四槽 Compose、原子切换 `apps-current`、安装 boot/recovery-only systemd unit 并执行 `daemon-reload`。禁止 Compose up/down/restart、systemctl start/stop/restart/reload、重建四槽、切换有效 text/image/account-test 颜色或触碰范围外服务。
7. 任一步失败必须自动恢复原 Router 内容和有效配置、原 `apps-current`、原 systemd unit，并保持 Router inode 与全部容器身份不变；自动恢复无法证明时进入 `manual_recovery_required`，禁止用裸 Docker、Compose、systemd、Router 写入或手工 symlink 继续。
8. 窗口结束前再次运行 adopter `plan`，状态必须为 `already-adopted`；controller `self-test` 和 `status` 必须通过。对比前后四槽 ID/image/created/started/restart/OOM、范围外容器、Router container/mount/device/inode 和有效 upstream，除 direct Router hash、受管 `apps-current` 与已审查 unit 外均不得变化。保留校验清单、备份、事务历史以及 controller/adopter 的 `previous` 版本作为恢复证据。

详细命令和停止条件以同一基础设施 commit 的 `docs/runbooks/20-sub2api-manual-deployment.md` 为准。接管成功后，legacy adopter 不再用于日常发布；应用变更默认走 `build -> plan-stage -> explicit promote (10% -> 50% -> 100% -> complete)`，仍支持精确 plan SHA 约束的分步 `plan`、`stage`；受控的文本超时配置变更走 `plan-config -> stage-config -> 10% -> 50% -> 100% -> complete`。

每次远端控制器命令都获取 `/run/lock/kkai-apps-release.lock`，在导入发布模块前验证版本目录、允许文件集合、root ownership 和每个文件 SHA-256，再验证主机名 `ovh-sys1-prod`、root/sudo 调用者及 Docker/Compose 必需能力。state 位于 `/var/lib/kkai/sub2api-release/state.json`。出现未完成 release 时，新 plan 和 stage 都必须拒绝。status 可对已完成状态执行 rebaseline/save，并非严格只读；不得将其描述为纯只读命令。

### 7.2 单次上传与精确 plan 审阅

按第 7.0 节预检通过且已核实本次制品后，使用匹配的 wrapper 启动以下会话。

```bash
"$R" plan-stage \
  --request "$REQUEST" --archive "$ARCHIVE" \
  --plan-output "$DIR/reviewed-plan.json"
```

会话只创建一个随机权限受限目录，正常路径 request/archive 各上传一次，保存且展示完整 plan，再等待执行者经 stdin 输入该计划的精确 `plan_sha256`。默认审阅超时 300 秒，可用 `--review-timeout-seconds 1..3600` 调整。执行者审阅镜像/归档/源码、scope/reason、固定 observation contract 和 installed controller identity、text/image 拓扑、目标/回滚/保护服务、router 和 current 坐标后提交该摘要。这是唯一计划审阅点；完整上线授权下由执行者完成，不再额外向用户索要相同确认。审阅期间不持生产发布锁；EOF、超时、摘要不匹配或结果不可验证均停止。

第二期 Mac 入口向 stderr 输出上传进度。传输期间每 15 秒采样，45 秒无进展告警，连续确认 120 秒无进展且文件不完整时中断，无法采样则清零停滞计时。仅 `plan-stage` 发出 plan 前的明确传输中断或已确认停滞允许自动重传一次。重查本地指纹、远端私有目录归属和 request 摘要，另用新文件。归档字节数和双端 SHA-256 不匹配立即停止。重传后仍须完整审阅计划，stage、promote 不自动重发。

仅在明确需要分步时才单独 plan 和 stage，各上传一次。分步 plan 也会写入远端临时目录，不适用于禁止接触生产的任务。

```bash
"$R" plan \
  --request "$REQUEST" --archive "$ARCHIVE" > "$DIR/reviewed-plan.json"
# 审阅完整文件后，提取该文件的精确计划摘要。
PLAN_SHA256="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["plan_sha256"])' "$DIR/reviewed-plan.json")"
```

plan 自动上传到唯一临时目录并只读检查 archive、当前四槽、有效 router、image/account-test 同色、`apps-current`、完整 `docker compose --profile '*' config --format json`、router mount/inode/hash 和目标映射。发现已有 10%/50% rollout、未知或多个 active、缺槽、router/Compose dependency 不一致、空/重复 targets 立即停止。本地/历史 RUNBOOK、manifest 和 `.codex` 制品不参与 active 判断；服务器 immutable tag 冲突在 stage 实际加载前再次检查。

### 7.3 stage candidate

以下命令仅用于分步 `plan`/`stage`；`plan-stage` 成功后已完成 stage，直接继续候选验收，无需再次执行：

```bash
"$R" stage \
  --request "$REQUEST" --archive "$ARCHIVE" \
  --expect-plan-sha256 "$PLAN_SHA256"
```

stage 在原全局独占锁内重新发现并计算版本明确的确定性计划安全投影，在归档旧 state、docker load、创建 release 或启动 candidate 前比较 `--expect-plan-sha256`。普通 stage 和 stage-config 都必须携带该精确摘要；旧 wrapper 缺参明确失败。投影绑定 request/archive/image/source、scope/reason、固定 observation contract、installed controller identity、稳定旧 state、完整规范化 Compose/manifest、text/image 拓扑、router/effective 配置及坐标、apps-current、相关容器配置/身份/生命周期。敏感环境原文仅在内存参与摘要；采集时间、健康探针日志、uptime、动态统计不参与。漂移则停止并重新 plan/审阅，不能复用旧批准或盲目重发；有效的原构建制品无需重建。摘要写入 state/audit/status；新 state 同时冻结 `observation_contract` 与 `controller_identity`，promote 和 recover-forward 要求同一契约与同一安装。

计划匹配不代替任何 stage 原校验。它仍验证 archive 双端 SHA-256、Docker-save 唯一 tag/config digest、服务器同 tag 不冲突、loaded image ID/platform/内嵌 version/commit 和第 3.1 节 migration contract，然后创建新的 root-owned immutable release。配置发布同样先 plan-config、审阅，再 stage-config 携带 `--expect-plan-sha256`。

stage 发出后，SSH 失败、超时或结果 JSON 不可验证均不能证明未执行。wrapper 保留远端上传目录，不自动重发、不在 EXIT trap 盲删归档。重连先核对全局锁、state/status 与实际身份，确认操作已结束后才精确清理；没有可用 state 时，status 单独不足以证明未执行，须以只读发现对照已审阅计划及制品后再决定新 plan。已成功 stage 不重复构建或 stage。

控制器在代码中重新计算并断言非空、无重复的 targets。`plan` 输出的 `compose_argv` 只用于审计，必须同时包含 `--no-deps`、`--no-build`、`--pull never`、`--wait`，并且末尾只能是控制器计算出的 `target_services`。操作员不能传 service 名，也不得复制该底层 argv 手工执行。日常发布禁止无服务名 `up`、`down`、`--remove-orphans`、`--force-recreate`、Compose restart 和 `systemctl restart kkai-apps`。

执行前后控制器对所有 `runtime_protected_services` 比较 `Id`、容器名、`Image`、`Config.Image`、`Created`、`State.StartedAt`、`RestartCount`、Compose/role/slot/traffic/runtime/release labels，并按发布前生命周期基线检查运行状态：原本运行的服务必须继续 running/healthy，原本停用的服务必须保持停用且 stopped health 状态不变，两者都必须 OOM=false。发布开始前已有的健康历史 restart 可以作为基线；事务期间任何 identity、StartedAt 或 RestartCount 变化都必须阻断。新候选必须 healthy、restart=0、OOM=false、image/version/commit 正确，并从 app-router 网络直连 `/health`。任一失败不得切流。应用和配置发布还须逐候选核对运行用户读取的定价资源与不可变镜像一致，确认启动定价初始化正常。日志不可读、跳过 fallback 合并或摘要不符时保留现场，禁止进入 10%。

### 7.4 10% -> 50% -> 100% -> complete

从本次 stage 结果取得 `RELEASE_ID`，只操作该 ID。下表每行是独立决策点。先执行第 7.6 节对应阶段的快照、校验和状态检查。灰度阶段再完成该级观察、逐组归因与窗口验证，全部通过才能执行本行命令。禁止批量执行。

| 当前证据标签 | 允许的下一步 |
| --- | --- |
| `stage`（`staged_0`） | `"$R" promote --release "$RELEASE_ID" --to 10` |
| `10` | `"$R" promote --release "$RELEASE_ID" --to 50 --confirm-gates-passed --error-window "$DIR/error-window-10.json"` |
| `50` | `"$R" promote --release "$RELEASE_ID" --to 100 --confirm-gates-passed --error-window "$DIR/error-window-50.json"` |
| `100` | `"$R" promote --release "$RELEASE_ID" --to complete --confirm-gates-passed --error-window "$DIR/error-window-100.json"` |
| `complete` | 即时验收后继续独立延迟验收，见第 8 章。 |

每次 `status` 都必须显示本次 release ID、预期 phase、`runtime_gate=passed`、真实 router SHA-256 和正确的 `apps_current`；新 R1 release 还须核对已审阅 plan SHA、冻结 observation contract/controller identity 与实际安装一致。控制器拒绝跳级，并在 50、100、complete 前机器校验上一级进入时间至少已过 120 秒。10%/50% 使用同一个请求级 rollout slot；image 与 account-test 必须同选 stable/candidate。access log 记录 rollout slot 和实际 upstream。

每次切换前都对 router container ID、实际 mount、device/inode/hash、`apps-current` link/inode/realpath、current Compose/manifest hash、candidate 和 `runtime_protected_services` snapshots 做 CAS。候选 router 在改 live 前用同一 OpenResty image 预检；live 通过 no-follow 文件描述符核对 inode 后原位写入，随后 `openresty -t`、HUP 现有 router，并确认 worker 代际变化和 effective config。任一步失败自动原位恢复 0% backup；自动恢复也失败时 state 进入 `manual_recovery_required`，禁止继续自动操作。

每一级由执行者检查 candidate/stable 自然流量中的成功终态、503/5xx、`response.failed`、本次故障特征、候选日志、health/restart/OOM 和即时回滚。阶段 status 通过即开始被动采集和归因。样本不足时延长观察。采集失败或证据不足暂停晋级，确认回归按第 9 章 rollback。

100% 和 complete 分开。只有 100% 观察窗通过后，complete 才先持久化预创建 symlink 的 device/inode/link 坐标，再以 CAS 原子更新并 fsync `/srv/kkai/apps-current`，指向含“candidate 默认、旧 active rollback profile、router dependency 已窄切换”的 final Compose。`completing` 和 `rolling_back` 都能按已持久化坐标幂等续跑；坐标不确定时只能进入 `manual_recovery_required`。旧 active 运行容器保持原身份作为即时回滚。

### 7.5 固定 v1 聚合证据与人工逐组归因

50、100、complete 使用批准的未标版本 v1 聚合 JSON 或 `schema_version: 1`；正常和显式接受路径均拒绝 v2/未知版本。每级仍至少观察 120 秒，正常路径使用正的 baseline/candidate samples 和完整 errors。text/both 的两侧 coverage 均需正的 Responses/SSE terminal successes、计数一致，普通门禁要求 candidate terminal failures 为零；图片的实际输出由用户自行验收。HTTP200、health、usage、`image_count` 不能单独证明成功。

批准的普通 evaluator 允许清洁 candidate，或所有错误均为 `origin: external_upstream`、`reason: overload|timeout`，且 wire/upstream status 都是 `408|502|503|504`。这是输入分类规则，机器不据此证明与 release 无关；执行者在普通通过前同样必须逐组检查独立来源，确认整次代码、配置、依赖、构建和路由差异未引入或放大。baseline rate 只作对照，不从 candidate 扣除；不删失败、不只选成功、不抹 failed attempt，也不把 HTTP200 in-band 失败改标为可重试 HTTP 错误。

完整上线授权已包含执行者逐组审阅和正常推进。独立证据证明 preexisting/client/external 且与本次完整变更无关时，不因该错误阻碍晋级，也不逐级再问用户。每组保留完整数量、独立脱敏证据及摘要、原因和整次变更未引入/放大的分析。混合桶先按真实原因拆分；unknown、部分解释、混合未解或实际回归不可豁免。R1 不 machine-validate v2 请求人口或逐组 proof schema，不能把 reason 字符串当因果证明。

诚实的无关错误证据被普通 evaluator 拒绝时，在同一 v1 文件添加批准的 `operator_acceptance`：精确 release_id、canary_entered_at、router_sha256、source_phase、destination，以及非空单行 reason（引用逐组审阅记录，最多 2000 字符）。对象不添加 v2 `attributions`。除下述纯图片缺样例外，两侧 samples 必须正。错误列表完整合法且总数不超过样本。审阅最终整文件后计算 SHA，为相应 promote 添加 `--accept-error-window-sha256 "$EVIDENCE_SHA256"`；具体结构见同版本附录。通过普通 evaluator 的文件必须走普通路径。

接受继续报告 `passed:false / classification:operator_accepted`，保存完整接受证据、转换、理由、执行者和自动门禁失败，不称为自动通过；每阶段按当前错误重新核对事实并绑定新文件摘要。接受错误后，实际控制器仍校验样本及终态覆盖、120 秒观察期、runtime/protected/rollback、身份、迁移和 CAS。

唯一缺样例外是用户对本次纯 `image` 发布明确授权的图片样本豁免。须按附录 Explicit image sample waiver 记录 `waive_image_samples: true` 和阶段绑定，至少一侧真实样本为零且双方无错误，保留完整观察期和实际计数。采集故障、text/both、已有错误或业务回归不能豁免。不能把普通上线指令视作豁免授权。

promote/complete 与 protected-service started_at 漂移的窄 forward recovery 保留批准 e459 语义，并要求新 release 冻结的 R1 契约与安装身份。不存在为普通 completion/recovery 新增的“持久化 v2 或相同 SHA/模式”前提，不补造历史证据。恢复仍须审阅原窗口和已留存的业务证据，精确 recovery plan/confirm，并核对 candidate、protected、rollback、有效 router 及 apps-current；结果不明不能盲重发。

### 7.6 每个阶段的快照与自然流量验收

仅对同一安装版本新 stage 的 release 执行。按第 7.4 节的进度逐次设置 `LABEL`，依次为 `stage`、`10`、`50`、`100`、`complete`、`delayed`，收尾后再取 `after-cleanup`。先取不会重建基线的联合快照，再运行本地核验并另存普通状态。命令逐条确认，失败时保留不完整文件另查原因，不覆盖已审阅的文件。

```bash
(set -C; "$R" snapshot --release "$RELEASE_ID" --phase "$LABEL" > "$DIR/snapshot-$LABEL.json")
"$R" verify --dir "$DIR" --phase "$LABEL"
(set -C; "$R" status > "$DIR/status-$LABEL.json")
```

仅 `10`、`50`、`100` 需要以下窗口。`N` 取当前数字标签。快照和校验命令不会采集自然流量。按同版本 `docs/runbooks/20-sub2api-release-evidence.md` 的 Phase evidence workflow，从本阶段 `entered_at` 起完整采集至少 120 秒，关联请求、实际槽位、失败及终态，保存 `window-N.json` 和逐组归因 `review-N.json`。不截断，不混用其他阶段证据。

```bash
N="$LABEL"
(set -C; "$R" prepare-window --dir "$DIR" --phase "$N" > "$DIR/draft-$N.json")
# 先按第 7.5 节逐组审阅，另存最终 error-window-N.json，再验证最终文件。
"$R" verify --dir "$DIR" --phase "$N" --window
```

草稿不会添加人工接受或样本豁免。仅在已获明确授权的图片缺样例外中，普通草稿因缺样被拒时按附录单独准备真实计数和接受记录，仍须通过最终核验。晋级只提交审阅后的同一文件，下一阶段复核转换和证据摘要。窗口通过不代替执行者对故障原因的判断。

阶段 status 通过后立即并行采集被动日志、检查运行状态并关联请求，保留成功/失败、进行中的请求和既有 deadline。生产流量不必清零；出现候选独有长尾、异常积压、超时或缺少控制器要求的终态证据时，暂停晋级并调查。

步骤 timing JSON 写 stderr，按第 6 章保存本地 `timings.jsonl`，stdout 保持 JSON 契约。三段观察最低 6 分钟保留，优化减少重复上传、空等和返工，不承诺总交付时间恰好 6 分钟。断线或响应不明先核对实际 state/身份，不重复 stage/promote。

`sub2api_observe.py`、v2 来源/人口/receipt 校验只作离线与 shadow，不主动发送探针，不生成独立业务 receipt，不授权生产晋级。其同步入口、natural text `terminal_not_observed`、natural image receipt、journald 缺口、SQL 关联与 carry-in/tail 限制详见同版本附录；shadow 缺口不能靠手填来源证明绕过，也不是 R1 所有自然请求必须附 receipt 的新要求。R1 不接受 v2 文件。

`kkai-sub2api-release advance` 和直接 Python 生产入口均在 SSH 前拒绝，生产只使用明确的 `promote`。未来启用要另行评审不可变控制器版本、真实日志后端支持和 shadow 接受，不在本轮添加运行时双契约或自动 fallback。

## 8. 上线验收

`complete` 后立即按第 7.6 节取证。经过约定的观察间隔后重新采集 `delayed`，记录两次独立时间戳和实际间隔，不用重读旧文件代替。两次都须 `status=complete`、`runtime_gate=passed`。分别复查以下门禁、发布后的脱敏 GPT/OpenAI 转发及错误窗口、保护服务、后台写入和旧槽可回滚性。

验收分为“通用门禁”和“本次发布专属门禁”。历史故障特征不是所有版本的固定检查项。

### 8.1 通用门禁

- 本次 scope 的有效路由指向新 candidate。
- candidate、rollback 和 app-router 均健康，无 restart、无 OOM。
- 候选直连与经 router 检查均成功。
- 真实受影响入口持续出现成功请求。已获授权的图片缺样例外须单列未验证项，不宣称真实图片请求成功。
- 检查新增 panic、数据库/Redis 错误、持续 5xx 和上游转发异常。
- OpenAI 流式请求不能只看 HTTP 200；还要检查 `response.failed`、业务错误类型和对应 request ID。
- 真实请求由用户自行验收。发布记录可注明用户反馈；执行者记录自然流量中的 Responses 完成与失败终态、图片角色健康和有效路由。
- `/srv/kkai/apps-current`、release manifest、实际 router 和容器镜像相互一致。
- router 备份存在，旧 active 槽仍可即时回滚。

### 8.2 本次发布专属门禁

根据本次 diff、回归测试和故障目标，在操作员发布记录和完成报告中写明要观察的入口、日志特征和预期行为。release request、immutable manifest 和 release 内 RUNBOOK 由控制器按固定 schema 生成，操作员不得手改。

例如 item-ID 错误、Cyber、审计、账号 failover、Chat、Responses 或 WSv2，只在相关发布中检查。禁止把某次历史事故的专属关键词永久当作所有上线的完成条件。

未通过通用门禁或本次专属门禁时，不得宣称上线完成。

## 9. 回滚

确认本次回归时保存原始现场，使用本次 ID 和匹配的 `R`，无需重建。先核实旧 active 直连 HTTP 200 和回滚坐标。对于已 complete 且有候选基线的发布，若候选仍运行、身份及生命周期未变，仅 Docker unhealthy 或直连 HTTP 5xx，允许控制器按 `rollback-unhealthy-candidate` 规则回滚。此时普通 `status` 可能失败，禁止重建故障基线。探测结果未知、路由或指针漂移时停止，禁止手改 router 或 `apps-current`。

首次 WS 两轮交接回滚时，控制器等待所有仍在运行的候选排空，包括健康检查失败的候选。重试时按上一版 Compose 核实已恢复的槽位。使用上述例外前须独立核实身份、IPv4/IPv6 连接和后台任务。仍有连接或证据不明时暂停并报告，禁止把健康检查失败当成已排空。

```bash
"$R" status
"$R" rollback --release "$RELEASE_ID"
"$R" status
```

控制器确认本次 scope 的旧 active 健康，只接受本 release 生成的 router hash，原位恢复备份并强制完成语法检查、HUP、worker 代际和有效拓扑验证，然后按已持久化 CAS 坐标恢复 `apps-current`，最后只恢复本次 candidate targets。范围外容器身份仍必须不变。

兼容 controller 升级前已 complete 的 legacy 或同契约 R1 release 保留获准 rollback，并允许 `rolling_back`/`rolled_back` 重试；此兼容性不放宽 promote/recover-forward 的精确安装身份要求。rollback 结果必须为 `rolled_back`，随后 `status` 必须回到稳定拓扑。失败候选和日志默认保留用于排查。若 state 已是 `manual_recovery_required`，通用自动 rollback 会拒绝；此时停止操作，另行启动经过审批的 break-glass 恢复，不得把本章改写成临时手工命令继续执行。

## 10. 完成报告

按第 4.2 节逐项记录开发 SHA、发布 SHA 和各角色交付结果。所有目标角色及适用的两轮交接通过验收后，写入发布标识与证据位置并移至清单的 `archive/` 子目录。部分交付保留剩余范围。失败、中断或回滚保留记录和原因，先核实恢复状态。用户暂缓或撤销时及时更新记录，未经重新授权不带入。

即时和延迟验收均通过后生成脱敏技术报告，核对阶段顺序、窗口摘要、上传耗时及回滚身份。另附发布后错误审阅、图片回执或未验收说明、后台写入对账、用户反馈与清理记录。仅有历史统计时单列，不补造明细。

```bash
(set -C; "$R" report --dir "$DIR" > "$DIR/technical-review.md")
```

只有以下证据齐全才可报告完成：

- 应用源码上线记录第 1.1 节两个分支的本地与远端完整 SHA、推送或已同步结果、核验时间。确认远端发布提交、构建 HEAD、request 的 `build_context.commit` 与镜像内嵌提交一致。本地提交可精确归档，无关未提交文件未进入归档或镜像。适用第 1.1 节历史重部署或纯配置流程时记录原版本和复用依据。
- 本地构建镜像标签、镜像 ID、架构和内嵌版本。
- 上传文件双端 SHA-256 和服务器加载结果。
- 已审阅的精确计划摘要，以及 stage/state/audit/status 中相同的 `plan_sha256`、固定 observation contract 和 controller installation identity。
- 发布 scope、旧 active、新 candidate 和 rollback。
- 实际 `target_services`、审计用 Compose argv，以及所有 `runtime_protected_services` 容器前后身份一致的门禁结果。
- `compose_immutable_services` 规范化定义全等，`compose_transition_services` 只有控制器允许的窄转换。
- 候选健康、直连、有效路由、自然流量和错误窗口结果。
- 各阶段 v1 聚合错误窗口、被动流量审阅和人工逐组归因记录；接受路径保留精确整文件 SHA 与完整证据，明确区分自动通过与 `operator_accepted`，unknown/回归不得接受。
- `apps-current`、router inode、router 备份及回滚路径。

以 `build`、`plan-stage`（或分步 `plan`/`stage`）、每一级 `promote` 和最终即时/延迟 `status` 的成功输出，加上有效路由、完整脱敏模型转发/错误窗口审阅及回滚就绪证据作为完成依据。最终 `status` 必须为 `complete` 且 `runtime_gate=passed`；只看到 `promoted` 或 100% 不代表完成。保留步骤耗时/字节数，样本不足时逐次报告，不把最低 6 分钟观察承诺成总交付时间。

“本地构建、上传镜像、蓝绿替换”用于应用源码上线时，同样须先完成两个分支的推送与核验。除上述必要门禁外，不得自动插入官方升级、历史补丁审计或无关服务检查来拖慢普通应用发布。

`complete` 和发布验收通过后，仍须执行第 11 章收尾；不得把业务上线成功等同于线上线下已经清理干净。完整发布指令已授权这项范围明确的例行清理，无需再次询问。

## 11. 发布后收尾与清理

每次成功上线后立即执行本章，不只检查本次上传目录，还要盘点本机和 `sys1` 的历史 Sub2API 残留。开始前必须有即时及延迟 `status=complete`、`runtime_gate=passed`，有效路由、错误审阅和回滚就绪证据。`stage`、`promote`、`completing`、`rolling_back`、`manual_recovery_required` 或结果未明时禁止清理；故障状态先保留现场。若发布已回滚，只有 `rolled_back` 且稳定拓扑重新通过验收后，才能按恢复规程清理该次失败制品，不做历史版本清扫。

先从当前有效 router、`apps-current`、完整 Compose/manifest 和四个 text/image 槽的实际 `Config.Image`、镜像 ID、容器状态重新确定保留集，分别覆盖两角色的 active 与 rollback；image 和 account-test 同槽。保留这些镜像及可用的本地归档、当前/回滚 release 所需资产、controller/adopter 恢复版本、router 备份、state/audit、request/manifest 和业务验收证据。不能凭颜色、日期、旧会话记录、单独的本机 Docker descriptor ID 或“当前没有流量”判断旧版本可删。

### 11.1 本地

- 先把 commit、archive、request、manifest、双端 SHA-256、镜像 ID、各级 `status`、被动流量审阅和回滚证据写入发布记录。
- 盘点本次临时 Docker context/上传 archive，以及本机所有 `kkai/sub2api` 镜像标签和 `artifacts/sub2api/` 下的历史 Docker archive。对镜像以精确标签/镜像 ID、四槽保留集、本机容器引用及保留期确认可删除性；对 archive 还须核对相邻 request 的标签、字节数和 SHA-256。只按精确标签/路径删除已证实不再用于当前或回滚槽的旧镜像和上传 tar。保留 request、manifest、探针、错误窗口与审阅记录，不删除历史证据目录。
- 对来源仍不明、archive 校验不符、仍被容器引用或保留期未到的制品停止该项删除，查清后再处理；不能把未处理残留报告为已清理。保留当前 active、rollback 所需的不可变镜像及其校验信息，直到约定的回滚保留期结束。
- 删除专用 merge worktree 前再次确认 `git status --short` 为空、没有未合并提交或用户改动；不要清理其他 worktree、未关联制品或用户文件。
- 不使用全局 `docker system prune`、按通配符删除镜像或宽范围 `rm -rf`。本次制品由 release ID 精确反查；历史制品由各自 request 和当前保留集共同证明归属及可删除性。

### 11.2 sys1

- 盘点本次和历史遗留的上传临时目录、预创建 symlink、闲置 Sub2API 镜像及候选制品。临时上传由同版本 wrapper 精确管理；先核对锁/state/身份、文件归属和操作已结束，再删除可证明不再需要的精确临时路径。stage 结果不明时保留现场。不得把清理变成重发 stage/promote。
- 闲置镜像或候选只通过已批准的控制器清理/恢复入口处理，必须确认四槽及其他容器、当前/回滚 manifest 和恢复资产均不引用。先确认实际安装身份和 self-test 的 `reviewed-image-cleanup` 能力。已启用时按同版本基础设施手册 Reviewed historical image cleanup 一节，使用至少 24 小时前的固定截止时间生成 `cleanup-plan`，核对保留集合和精确删除项，单独审阅该计划摘要后才可 `cleanup-apply --expect-plan-sha256`，随后重新盘点复核。来源不明的一律保留。未启用且盘点发现此类残留时，记录精确清单和负责人，将受控清理能力作为独立基础设施变更实施、验证并继续处理残留，不在普通应用发布现场临时升级控制器。此期间可先报告业务上线成功，但清理保持未完成，直到残留处理完毕。禁止直接执行 Compose、`docker image rm`/`docker rmi`、systemd 操作或修改 router 来绕过控制器。
- 保留 active/rollback 镜像、旧 active 容器、router 备份、`apps-current`、release manifest、事务历史和 controller/adopter 的恢复版本。
- 清理后按第 7.6 节取 `after-cleanup` 快照，执行 `verify` 和 `status`，再用 `"$R" report --dir "$DIR" --format json` 另存最终摘要，确认没有未完成 release、没有 orphan target、四槽 active/rollback 健康、router inode/hash 与 `apps-current` 一致，且本次及可确认的历史上传临时路径已消失。本机复核保留标签/归档仍在、删除集已消失。

### 11.3 收尾报告

报告同时记录本机与 `sys1` 的盘点范围、“保留项”和“已清理项”的 release ID、精确标签/路径、镜像 ID 或文件 SHA-256、字节数、执行时间与操作者，以及清理后的状态和回滚证据。明确区分“上线完成”和“清理完成”；有无法归属、没有安全清理入口或尚未处理的残留时，列明数量/原因并继续处理，不能以只清本次 tar 或 `/tmp` 宣称线上线下都已干净。

### 11.4 回到开发分支

收尾后回到 `develop` 所在工作区，保留独立发布工作区的分支和精确提交。若共用一个工作区，确认干净且没有未结束的集成后再切回 `develop`。核对开发侧是否已包含本次修复和升级内容，按实际差异同步发布侧独有的修改并复验，避免重复应用已选取的补丁。核验原有未完成文件、暂存状态和未跟踪文件。遇到冲突或可能覆盖本地工作时保留现场，单独报告未同步内容。

发布中断时先记录两分支、各自核定提交、推送和远端核验进度，以及已有的 release ID、阶段、制品和证据目录。保留原工作区与恢复坐标，按原事务核实结果后再继续，不通过重发或重置分支判断进度。
