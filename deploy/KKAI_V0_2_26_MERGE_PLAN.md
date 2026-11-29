# Sub2API v0.2.26 与 KKAI 合并方案

2026-11-29，北京时间。**从官方正式 tag `v0.2.26` 建 `release/v0.2.26-kkai`，以官方为第一父、11 月 27 日实际发布的 KKAI 提交 `44c2152d65` 为第二父，做一次双父合并。** 直接在这个合并里吸收官方已接管的实现，保留仍有生产调用方的 KKAI 行为。通用利润准入沿用三方相同的实现。两种角色都执行本版改动，建议后续发布范围为 `both`。[官方发布说明](https://github.com/Wei-Shaw/sub2api/releases/tag/v0.2.26) · [上次生产发布记录](../../kkai-infra-warmup/artifacts/sub2api/v0.2.25-44c2152d65/release-result.md)

## 基线和覆盖范围

| 输入 | 已核对的值 |
| --- | --- |
| 共同基线 | 官方 v0.2.25，`348997267d756eab5729bb6b78a275a15d18796a` |
| KKAI 基线 | `44c2152d658558b1a2a3ec3647491c8a13bca779`，本地 `release/v0.2.25-kkai` 干净。原始工程目录停在 v0.2.24，缓存的 fork 跟踪引用停在 `cc2a6bd44`。用生产发布记录和实际本地分支定基线 |
| 官方目标 | v0.2.26 于北京时间 11 月 28 日 16:23 发布，`9494105c7e350937a61bd78b3f913a5a10867f58`，源码树 `6f7ef172df4e2c9b28b81603e4c7131a9e3dd39b` |
| 归档验证 | 官方该提交的源码归档 SHA-256 为 `d233c85ede5f5ffc584ce1e3e51d7bc9ef3c8f41834503373cc14004044fd3d0`。按 Git 模式和 blob 校验全部 4,830 个文件，重算根树与官方相同 |
| 差异 | 官方 152 个提交、201 个路径。KKAI 对共同基线有 582 个净变动文件，拆开重命名前后为 590 个路径。并集 750，其中官方独有 160、KKAI 独有 549、双方共同修改 41 |
| 三方预演 | 明确指定共同基线，以经核验的官方树预演。41 个共同路径中有 10 个文本冲突、30 个自动合并、1 个内容相同。原始预演树为 `87ef972b514974fe4b021c15b9289ec5cfea5531` |

逐文件清单列出两边的增删改、处置、三方原始 blob 和机械合并结果。冲突路径的最后一列指向含冲突标记的原始结果。正式合并时按本文处置，每一行最终能对应到保留、修改或删除的实际版本。[750 路径清单](kkai-v0.2.26-merge-paths.tsv) · [官方两版差异](https://github.com/Wei-Shaw/sub2api/compare/v0.2.25...v0.2.26)

## Fork 退休和保留决定

| 决定 | 实施边界及依据 |
| --- | --- |
| 退休独立维护的 `terminal_info` 基础修复 | KKAI `4033c4d4fb` 与官方 `88b1924bd971` 对生产识别器的两行变更一致，交给官方维护。保留该 KKAI 提交里的 HTTP/compact 往返测试、`cc2a6bd443` 的缺 call_id 脱敏诊断，以及 `44c2152d65` 对浏览器、Git、代码审查、LaTeX 桌面上下文和已声明同名工具的区分。11 月 27 日的生产探针用相同的桌面上下文输入在旧槽得到 400，在新槽得到 200 和完整终态 |
| 吸收官方替换的 Raw Chat 旧 Ollama 专用调用 | 这个旧调用源自官方 v0.2.25，KKAI 在同一位置加入了 429 恢复观察。请求、流式行、缓冲响应分别走官方 `applyRawChatCompletionsReasoningCompat*`。新入口已包含 Ollama 默认行为，也支持显式开启的 OpenAI API Key。模型 max-tokens clamp 独立执行。保留 KKAI 的 `observeOpenAI429RecoveryOutput`，按实际输出识别恢复 |
| 合并账号分配页的代理刷新，退休失败即丢计数逻辑 | 新版官方在弹窗使用 `getAllWithCount`，KKAI 已有可分配代理投影。创建、编辑、批量分配共用现有 `GET /admin/proxies/options`。该投影已有 `account_count`、`selectable`、过期状态，不含凭据。采用官方刷新顺序及含零计数显示。复用 KKAI 的弹窗打开入口，移除重复 watcher 和第二份列表，批量创建部分成功时刷新。管理员代理管理页继续使用其管理接口 |
| 采用官方的成功转发条件绑定，沿用通用利润准入 | `GatewayService.BindStickySessionAfterProfitAdmission` 在官方 v0.2.25、官方 v0.2.26 和 KKAI 三个输入中函数体逐字相同。直接保留它对利润门、缓存读失败及其它账号已有绑定的处理。官方新引入的 `BindStickySessionUnlessRebound` 用 Redis 原子比较并写入（CAS）保护成功转发后的绑定。把 CAS 移到提前准入阶段会新增 fork 差异，而且不支持 CAS 的适配器会退回无条件写入。这次升级只接入官方成功转发路径。OpenAI 专用绑定继续承担 Guardian、选择器保护、旧键回读/双写和不同 TTL |
| 保留 KKAI 条件删除与失效恢复 | 官方 CAS 服务于成功请求写回。KKAI `CompareAndDeleteSessionAccountID` 用于旧续接失效时按预期账号删除，且有独立调用方。两段操作共用既有键布局，各自验证“另一个请求已改绑”的行为 |
| 保留仍有调用方的功能和历史输入兼容 | AUTH 账号探测的并发 401 保护、账务分组和出口配置的事务、可信 NewAPI 归属与 TTFT、图片失败证明及退款幂等、实际模型/tier 计费、出口池租约和 Spark 影子、原生 WS/STATE、首输出和重试预算均有实际调用。沿用 v0.2.25 对出口池 `shadow` 预演及 7 个冗余函数的退役结果。Spark 影子账号独立使用。分组调度覆盖、五小时暖机、整流缓存等历史退役继续保留必要的旧输入过滤、路由和迁移兼容 |

[官方终端上下文改动](https://github.com/Wei-Shaw/sub2api/commit/88b1924bd9711a458c5e78deb45c0178725e0810) · [KKAI 上一版取舍](KKAI_V0_2_25_MERGE_PLAN.md) · [历史退役记录](KKAI_FORK_RETIREMENT.md)

## 十处文本冲突的解法

| 文件 | 应取的内容与验收点 |
| --- | --- |
| `backend/internal/handler/openai_gateway_handler.go` | 在最终失败分支先处理本地 Sol/Terra 工具能力不匹配，保留原始 400。该次未向上游发包，避免算作账号故障或真实派发。其他可重试失败沿用 KKAI 耗尽标记、120 秒首输出和 11 次真实派发预算。校验新号可接管、全不支持、非法推理强度和流已输出的路径 |
| `backend/internal/handler/openai_page_context.go` | 采用官方 `terminal_info`，保留 KKAI 较广的桌面上下文识别、重复 JSON 键检查和已声明工具优先级。带真实 call_id 的工具输出保持原配对 |
| `backend/internal/handler/openai_page_context_test.go` | 共享一份上下文名列表，接入官方的原始 400、规范化成功、转义、类型和重复键测试。保留独立 HTTP、压缩重放和诊断测试 |
| `backend/internal/repository/content_moderation_repo_test.go` | 分成两个完整测试函数，分别断言 `image_safety` 排除于普通错误筛选，以及可信 NewAPI 身份搜索的 SQL 参数和绑定顺序 |
| `backend/internal/repository/gateway_cache.go` | 将 compare-and-bind 与 compare-and-delete 各自保留为完整 Lua 和 Go 方法。覆盖空键、相同账号续期、可替换旧账号、并发改绑、预期账号删除 |
| `backend/internal/service/gateway_service.go` | 同时保留两种可选缓存接口。账号健康归因一并豁免本地能力不兼容、请求级瞬态和会话级故障。现有账号级凭据失败仍按原规则记录 |
| `backend/internal/service/openai_gateway_chat_completions_raw.go` | 缓冲响应先走官方通用 reasoning 处理，再观察 429 恢复输出。与请求、SSE、非启用账号的行为对齐 |
| `frontend/src/views/admin/AccountsView.vue` | 保留出口目录、权限、验证、表单事件与详情加载。代理仅取脱敏 options。瞬态失败仍显示旧计数，禁用旧行的分配。最新请求返回 401/403 时清空缓存，禁止更早请求恢复列表。旧响应不能覆盖较新的成功。新建后兼顾表格与计数刷新 |
| `frontend/src/views/admin/__tests__/AccountsView.sparkShadow.spec.ts` | 保留 Spark 和出口目录原测试，分别断言显示行数及可选行数。瞬态失败后旧行可见、可选数为零，且可用出口目录仍能加载 |
| `frontend/src/views/admin/__tests__/AccountsView.usageWindowsHint.spec.ts` | 使用实际的 options 与出口目录测试桩，保留窗口提示、权威 reset 时间和 KKAI 用量显示。同步适配其它自动合并或官方单边的 AccountsView 测试桩 |

## 自动合并后仍须核对的行为

- **协议和计费。** 接收无 index 的并行工具调用、分片工具名、对象型 arguments、Anthropic URL 图片、Gemini thought signature。Chat 转 Responses 的长度截断以 `response.incomplete` 和 `max_output_tokens` 结束。边界已提交的流应结束并记录已有用量。完成、截断和上游错误分别计数。验证原生 Anthropic 的 `message_start.output_tokens` 在中断时保留，后续累计 delta 取最终值，防止重复扣费。桥接的 thinking/reasoning tokens 与用量采样保持独立。compact 失败事件带请求模型，注释心跳按请求跨尝试累计，和真正输出分别判断。
- **定价、模型与渠道。** 接收 Kimi K3.1 Pro 路由、显式 reasoning 和内置参考价。裸 `k3.1-pro` 的内置输入/输出价为每百万 token 2/10 美元，测试渠道自定义价和远端定价覆盖。渠道的 `expose_response_model` 默认关闭，用户展示按最终响应模型、上游模型、请求模型依次取值。普通用户的列表和详情都要核对权限与请求模型，管理员保留映射、实际模型、tier、成本归属。明确区分 Codex `image_input_models` 的图片输入能力与生图计费。
- **调度与上游。** 接收 Antigravity 明确配额耗尽时立即换号、最终 reset、小数利用率、Claude MCP 和并行工具修复。覆盖裸 429、全池耗尽的 503/502、Gemini 老 CLI 的 SSE 注释兼容、智谱过载短冷却。OpenAI 传输不可达的 30 秒与代理鉴权的 10 分钟分别验收。保留 KKAI 的账号/模型/出口归因、同账号重试与真实派发上限。普通与流式 OpenAI、Sol/Terra、DeepSeek、OpenCode、Grok 按各自入口检查。
- **图片和风控。** 官方 `image_safety` 只为可判定的上游安全拒绝留证。生成和编辑均核对请求归属、脱敏和只记一次。覆盖成功图片、已部分交付、提交后未知、普通参数 400、可重试 5xx 和明确拒绝。`image_safety` 仅写日志。已有退款仍按实际交付与失败证明处理。官方异步写日志前只提取 Sub2API 用户和 Key。对经过 NewAPI 的请求，正式合并时在启动协程前从已验签的请求上下文提取身份，复用 KKAI 已有的可检索字段和脱敏规则。直连请求沿用本地归属，非法签名走现有中间件拒绝路径。用同一网关请求 ID 核对生成、编辑各自只有一条留证记录。这个归属适配属于正式候选新增回归范围。[官方图片留证实现](https://github.com/Wei-Shaw/sub2api/blob/v0.2.26/backend/internal/service/content_moderation_image_safety.go)
- **后台、配置和构建。** 接入账号今日统计和趋势的上游错误数，Ops 关闭或查询异常时保留正常用量。Wire 的 provider 同时需要 Ops 和 KKAI 的 OpenAI 身份服务，核对生产生成图。接收代理出口 IP/最后检测时间、用户名列和导出、配额布局、登录及授权 UI、按需审核队列、长请求内存调整和官方模型提示词。对齐 `gateway.antigravity_gemini_omit_include_thoughts`、`OPENCODE_USER_AGENT_VERSION`、`openai_chat_reasoning_content` 的默认值及显式配置。**两边的源码 VERSION 实际都是 0.2.25**，正式合并主动写为 0.2.26。
- **数据库。** 原始预演相对 KKAI 基线的 325 份 SQL、迁移契约与 runner、Ent、应用 Dockerfile、Go 依赖及前端锁文件字节一致。可按无新增迁移准备。发布时由实际镜像的 `-migration-contract` 和生产账本决定是否兼容。

## 正式实施和上线顺序

1. 编写方案时应用仓库缺少正式 v0.2.26 Git 对象，本轮在隔离目录使用已核验的源码归档。正式落地以本地 tag 为起点，对照上表的 commit、tree 和共同基线。届时若仍缺对象，按手册第 5.1 节走单独授权的目标 tag 同步。确认 `release/v0.2.25-kkai` 仍指向 `44c2152d65`。如果生产基线前移，把新增提交加入清单再合并。旧工作区的 14 个修改对应上一版已合入的 `0c7c5a508` 退役补丁。以提交作为本轮输入，保留原工作区。
2. 从正式 tag 建干净工作树，执行 `git merge --no-ff --no-commit 44c2152d65`。按十处解法处理冲突，复核 30 个自动合并项以及跨文件调用。将冲突解法、必要的跨文件适配、对应回归和 `backend/cmd/server/VERSION` 的 0.2.26 一并纳入可构建的合并提交。两个父提交、最终树、迁移目录和每项退休均可独立核对。若正式 tag 下预演结论有偏差，以真实冲突和测试为准。
3. 正式候选先复跑下面的定向检查，再补真实 Redis 并发绑定/删除、PostgreSQL 用量与风控查询、价格覆盖、图片退款与部分交付、Wire 生成一致性，以及前端类型和生产构建。覆盖代理列表成功、失败、权限变化、编辑与批量分配。对在刷新前已选中、提交前已失效的代理，验证实际提交时服务端的分配授权与过期检查。已有账号只改无关字段时保留原绑定。旧版记录的三个 service 失败组是 Codex 父缓存键、客户端断连收尾、Grok 搜索规则。本版改到相邻路径，出现失败时用相同输入对照两个版本并逐项归因。
4. 蓝绿建议 `scope=both`。文本角色执行工具协议、SSE 终态、调度及用量变更。图片角色执行生成/编辑的安全拒绝留证与图片处理。Mac 从最终精确提交构建唯一镜像，上传 sys1。11 月 27 日的 `44c2152d65` 是文本热修复记录。发布当天分别读取当前有效路由和两角色的旧制品身份，控制器据此确定各自的候选和回滚槽。通过实际镜像迁移门禁后，按 10% → 50% → 100% → complete，每级至少 120 秒。正常文本流读取 `response.completed`，另用受控样本核对预期截断 `response.incomplete`，解码真实图片，核对图片/账号测试路由和退款归属。保留失败及逐组证据，据证晋级或按本次 release ID 回滚。完成后核对即时、延迟和清理后状态、router inode、备份和两角色旧槽。[生产手册](/Users/tokk/Documents/Codex/runbooks/sub2api-upgrade-and-deployment.md)

下列命令供正式合并使用。`merge-tree` 有文本冲突时按约定返回 1 并输出预演树。暂存解决结果后检查空白及冲突标记，提交后核对两个父对象、共同基线、迁移和依赖。

```sh
export GIT_NO_LAZY_FETCH=1
git rev-parse 'v0.2.26^{commit}' 'v0.2.26^{tree}'
git merge-base v0.2.26 44c2152d65
git merge-tree --write-tree --name-only --no-messages --merge-base=v0.2.25 v0.2.26 44c2152d65
git diff --cached --check
# 合并提交生成后
git rev-parse HEAD^1 HEAD^2
git diff --exit-code 44c2152d65 HEAD -- backend/migrations backend/internal/repository/migration_contract.go backend/internal/repository/migrations_runner.go backend/ent Dockerfile backend/go.mod backend/go.sum frontend/pnpm-lock.yaml
git archive --format=tar HEAD >/dev/null
```

## 本轮预演验证

以下命令在正式建分支前的隔离目录完成。后端共 **43 个不同的顶层定向用例通过**，含 13 个协议转换用例和 30 个合并方案用例。第一组验证官方变动、与 KKAI 无冲突的协议转换包，后两组验证临时解决 Go 冲突的候选。第二组中 `internal/server` 仅验证编译，没有匹配用例。Redis 条件绑定的单元验证不能代替正式候选的真实 Redis/PG 集成检查。

```sh
GOTOOLCHAIN=local GOPROXY=off go -C backend test -json -tags unit ./internal/pkg/apicompat -run '^Test(ChatBridgeTerminalEvent_|Stream_(ParallelToolCallsWithoutIndexStaySeparate|ToolCallFragmentsWithoutIndexContinueLastCall|IndexedParallelToolCallsUnchanged)|AnthropicRequestBridges_ImageSources|ResponsesToAnthropicRequest_Allows(FunctionCall|ToolSearchCall)ObjectArguments|ResponsesInputItem_UnmarshalArgumentsStringAndNull|AnthropicUsageOutputTokensDetailsRoundtrip|AnthropicThinkingTokensBecomeReasoningTokens|AnthropicStreamThinkingTokensUseLatestReportedValue)' -count=1 -timeout=45s
GOTOOLCHAIN=local GOPROXY=off go -C backend test -json -tags unit ./internal/handler ./internal/service ./internal/repository ./internal/server -run '^Test(NormalizeCodexTerminalInfo|NormalizeCodexDesktopContextRenderers|OpenAIResponses_(DesktopContextInHistory|TerminalInfoCompactionRoundTrip)|DiagnoseOpenAIMissingCallID|OpenAIResponsesTools|RawChatCompletionsReasoning|OpenAIImagesSafety|BuildContentModerationLogWhere|GatewaySticky|BindStickySessionUnlessRebound|GetTodayStatsBatch_(Attaches|Omits)UpstreamErrors)' -count=1 -timeout=65s
GOTOOLCHAIN=local GOPROXY=off go -C backend test -json -tags unit ./internal/handler ./internal/service ./internal/repository -run '^Test(Responses(SolToolsFailoverExhausted|SolToolsCapabilityFailover|TerraToolsCapabilityFailover|InvalidReasoningDoesNotFailover)|GatewayMessagesStickyWritebackAfterForward|GatewayCacheCompareAndBindSessionAccountID|ApplyRawChatCompletionsReasoningCompatLeavesForeignAccountsUnchanged|IsOpenAIImagesSafetyRefusal|ContentModeration.*ImageSafety|OpenAICompact.*(Keepalive|FailureCreatedAt))' -count=1 -timeout=60s
```

前端首轮 6 文件、59 项，58 过、1 败。失败用例证明“保留旧计数”会让旧代理继续可选。修订方案后，用例分别验证旧计数可见、可选数为零、新权限结果优先。新增权限拒绝后迟到成功也不能恢复选项的用例。两个受影响文件 37/37 通过，修正出口目录测试桩后，最近范围的 lite 文件 18/18 通过。按 6 文件去重，前后共 **60 项通过**。全仓套件、正式镜像构建和生产验证留到实施及发布阶段按相应门禁进行。

```sh
# 在隔离候选的 frontend 目录执行
pnpm exec vitest run --no-cache src/views/admin/__tests__/AccountsView.lite.spec.ts src/views/admin/__tests__/AccountsView.sparkShadow.spec.ts src/views/admin/__tests__/AccountsView.usageWindowsHint.spec.ts src/components/common/__tests__/ProxySelector.accountCount.spec.ts src/views/admin/__tests__/ChannelsView.exposeResponseModel.spec.ts src/views/admin/__tests__/RiskControlView.spec.ts
pnpm exec vitest run --no-cache src/views/admin/__tests__/AccountsView.lite.spec.ts src/views/admin/__tests__/AccountsView.sparkShadow.spec.ts
pnpm exec vitest run --no-cache src/views/admin/__tests__/AccountsView.lite.spec.ts
```


## 正式合并和本地验证记录

2026-11-29。正式 tag 与前述 commit、tree、共同基线一致。发布分支为 `release/v0.2.26-kkai`。实际合并出现的十个冲突与预演逐项相同，其余 740 个输入路径在处理跨文件适配前均与预演的 Git 模式和 blob 一致。已将源码版本写为 0.2.26。

- 退休重复的终端识别修复与旧 Ollama 专用调用，账号分配弹窗统一读取脱敏代理选项。通用利润准入沿用三方共有的实现。
- 核查真实路由时发现，既有 NewAPI 验签中间件只处理文本。图片生成、编辑及对应根路径别名现已接入同一签名校验。直连和仅带旧标签的图片请求按本地身份处理。有效签名提供可检索的用户、令牌和请求 ID，来源 URL 在风控日志中脱敏。生成与编辑都通过了真实处理器回归，保留本地账务身份和仅留证行为。第一次专项测试期待来源 URL 原文，与现有脱敏契约冲突。修正断言后通过。
- 正式候选的后端定向单元测试合计通过 **119 个顶层用例**。PostgreSQL 与 Redis 来自本地 Docker 测试容器，4 个集成测试入口通过，其中 Redis 套件包含 13 个子项。覆盖旧绑定并发清理与改绑、用量聚合、按已验签身份检索图片安全记录，以及该记录与审核错误、处罚计数的区分。
- 前端 10 个文件 80 项通过。对齐 5 个账号页测试文件的目录桩后复跑 38/38 通过。生产前端构建通过，包括 3 项语言资源测试、Vue 类型检查与 Vite 构建。Wire 重新推导的结果与提交文件一致。带 embed 标签的本地 Go 可执行文件报告 0.2.26，325 份内嵌 SQL 的 SHA-256 与源码逐项一致。
- 本轮验证范围是本地合并。全仓套件、生产镜像构建、生产数据库契约核验及蓝绿流量门禁均未运行。

正式候选在发布工作树执行了以下命令。后端主命令为

```sh
GOTOOLCHAIN=local GOPROXY=off go -C backend test -mod=readonly -tags unit -json ./internal/pkg/apicompat ./internal/handler ./internal/handler/admin ./internal/service ./internal/repository ./internal/server ./internal/server/middleware -run '^Test(ChatBridgeTerminalEvent_|Stream_(ParallelToolCallsWithoutIndexStaySeparate|ToolCallFragmentsWithoutIndexContinueLastCall|IndexedParallelToolCallsUnchanged)|AnthropicRequestBridges_ImageSources|ResponsesToAnthropicRequest_Allows(FunctionCall|ToolSearchCall)ObjectArguments|ResponsesInputItem_UnmarshalArgumentsStringAndNull|AnthropicUsageOutputTokensDetailsRoundtrip|AnthropicThinkingTokensBecomeReasoningTokens|AnthropicStreamThinkingTokensUseLatestReportedValue|NormalizeCodexTerminalInfo|NormalizeCodexDesktopContextRenderers|OpenAIResponses_(DesktopContextInHistory|TerminalInfoCompactionRoundTrip)|DiagnoseOpenAIMissingCallID|OpenAIResponsesTools|RawChatCompletionsReasoning|OpenAIImagesSafety|BuildContentModerationLogWhere|GatewaySticky|BindStickySessionUnlessRebound|GetTodayStatsBatch_(Attaches|Omits)UpstreamErrors|Responses(SolToolsFailoverExhausted|SolToolsCapabilityFailover|TerraToolsCapabilityFailover|InvalidReasoningDoesNotFailover)|GatewayMessagesStickyWritebackAfterForward|GatewayCacheCompareAndBindSessionAccountID|ApplyRawChatCompletionsReasoningCompatLeavesForeignAccountsUnchanged|IsOpenAIImagesSafetyRefusal|ContentModeration.*ImageSafety|OpenAICompact.*(Keepalive|FailureCreatedAt)|OpenAIGatewayHandlerImages_|ContentModeration.*(CyberPolicy|ImageSafety)|NewAPIAttribution|KimiK31|NewModelPricingChannelOverrides|GetModelPricingWithChannel_|BatchImageSettlement|ForwardOpenAIImagesAPIKey_|OpenAIGatewayServiceForwardImages_OAuthBatch|ProxyOptionsNeverExposeCredentials|AccountEgressRuntimeRejectsInactiveOrExpiredProxy|GatewayCacheCompareAndDelete|ContentModerationRepositoryCount|GatewayProfitControlAfterAdmissionBindSemantics)' -count=1 -timeout=100s
GOTOOLCHAIN=local GOPROXY=off go -C backend test -mod=readonly -json -tags unit ./internal/handler/admin ./internal/repository -run '^Test(ScopedProxyRead|WritableProxyTargetMustBeActiveAndUnexpired|ProxyShareLockAllowsDeletedSourceButRejectsDeletedTarget|ReadAccountConfigurationLockPlanSeparatesLegacyTargetFromSources)' -count=1 -timeout=45s
GOTOOLCHAIN=local GOPROXY=off CI=true go -C backend test -mod=readonly -tags integration -json ./internal/repository -run '^(TestGatewayCacheSuite|TestImageSafetyLogVerifiedIdentityFilters|TestUsageLog_(GetStatsWithFilters_AggregatesAndEndpoints|UpstreamModelMismatchFilterAndPartialIndex))$' -count=1 -timeout=150s
GOTOOLCHAIN=local GOPROXY=off go -C backend run -mod=readonly github.com/google/wire/cmd/wire diff ./cmd/server
CGO_ENABLED=0 GOTOOLCHAIN=local GOPROXY=off go -C backend build -mod=readonly -tags embed -o /private/tmp/sub2-v026-plan.DE20tNEp/sub2api-v026 ./cmd/server
/private/tmp/sub2-v026-plan.DE20tNEp/sub2api-v026 -version
/private/tmp/sub2-v026-plan.DE20tNEp/sub2api-v026 -migration-contract
```

在 frontend 目录运行

```sh
pnpm exec vitest run --no-cache src/views/admin/__tests__/AccountsView.{lite,sparkShadow,usageWindowsHint,bulkEdit,priorityColumn,schedulerScore,selectAllResults}.spec.ts src/components/common/__tests__/ProxySelector.accountCount.spec.ts src/views/admin/__tests__/{ChannelsView.exposeResponseModel,RiskControlView}.spec.ts
pnpm exec vitest run --no-cache src/views/admin/__tests__/AccountsView.{bulkEdit,priorityColumn,schedulerScore,selectAllResults,lite}.spec.ts
pnpm run build
```
