# Sub2API v0.2.27 与 KKAI 合并方案

2026-12-04，北京时间。建议从官方正式 tag 建 `release/v0.2.27-kkai`，第一父为 `4f41f253f4422753ce7ba16f7ad7ab5d0bdf05e5`，第二父为 `42fbbdef1d7876f9ee316304374aeb39751a7902`。一次双父合并保留两边历史，按下表消除行为重复。实施时采用独立干净工作区。当前工程目录停在 v0.2.24，并有未提交的 egress、账号及 handler 改动，这批工作有独立来源，不纳入本轮移植。

## 核实的输入

| 输入 | 核验结果 |
|---|---|
| 官方版本 | v0.2.27，北京时间 12 月 2 日 16:35 正式发布。与 v0.2.26 的共同祖先为 `9494105c7e350937a61bd78b3f913a5a10867f58`，领先 86 个提交，修改 179 个路径 |
| 两个生产角色 | 12 月 3 日发布后记录中，文本为 `d640a9f89a`，图片为 `42fbbdef1d`。本地验证前者是后者祖先，后者也是干净的 v0.2.26 release 分支头。11 月 29 日最初合并提交之后的 5 个热修都在第二父中 |
| 官方源码 | 通过本机 Clash 只读查询 latest、commit 和 compare，下载按提交固定的源码归档。归档 SHA-256 为 `54e3ab1875535892156eb7d470dd31e9ddc101c5a5d66692e4190b736e55621b`。隔离 Git 库从全部 4,865 个文件重算根树为 `b9d550738f6deda05c8cf08603e71eecf506646d`，与官方提交一致。应用库当前缺正式 tag 和提交对象；正式实施时按手册 5.1 单独同步该 tag 或导入可核验的本地 Git 对象 |
| 三方预演 | 以 v0.2.26 为显式共同基线。KKAI 相对基线净变更 597 个文件，拆开重命名为 605 个路径。两边并集 734 个路径，其中官方独有 129、KKAI 独有 555、双方共同修改 50。共同修改中 35 个自动合并、15 个文本冲突。临时合成提交只用于预演，原始预演树为 `15884ced7df90a1b8282980ec58d1a9168bfbc50`，包含冲突标记 |

[官方发布说明](https://github.com/Wei-Shaw/sub2api/releases/tag/v0.2.27) · [官方两版对比](https://github.com/Wei-Shaw/sub2api/compare/v0.2.26...v0.2.27) · [上次发布记录](../../kkai-infra-warmup/artifacts/sub2api/v0.2.26-kkai-image-capacity-42fbbdef1d/release-result.md) · [734 个路径的逐项清单](kkai-v0.2.27-merge-paths.tsv)

## Fork 退休、融合与保留

| 处置 | 具体边界与验收 |
|---|---|
| 退休桌面上下文的枚举式入口 | 采用官方 `mayContainCodexAgentContext`、`ResponsesInputHasAgentFunctionCallOutput` 和安全标签渲染。退休 KKAI 为识别浏览器标签页而绑定 Chrome/IAB 文案的分支，以及只为发现新增上下文而不断扩展的入口前缀表。官方还接受非空的 JSON 格式浏览器标签列表。对未声明的普通新名称接入官方行为；将旧 `unrecognized_output` 一概期待 400 的断言改为新名称可读、已声明工具仍要求配对的成对用例 |
| 保留桌面协议边界 | 在通用渲染前保留 `declaredCodexAgentTools`，覆盖声明、children、additional_tools、tool_search_output；已有 call_id、其他 namespace、重复键按相应原协议处理。保留编号页面和 KKAI 有明确结构契约的快照、编辑分片等格式校验，坏分片不可落入“未知名称”兜底。诊断仍调用 `CodexDesktopContextName`，保留脱敏分类。原样 heartbeat 属于 `codex_app/automation_update`，完整保留 `9c47d2eca9` 与 `d640a9f89a` 的顺序、幂等、拒绝原因和禁止记录正文的约束 |
| 退休通用裸拷贝 Retry-After | 普通上游 429 统一使用官方解析、向上取整与配置上限（默认 300 秒），对普通 5xx、容量卸载、模型 404 和未知恢复时间按官方条件省略。预演中 `copyFailoverRetryAfter` 的定义已消失，冲突分支仍调用它；清点全部调用并从普通转发中删除。把无账号分类的响应头写入放到最终分类和流提交检查之后，避免先写 fallback 的 2 秒、再覆盖为另一类错误。保留可辨认的 KKAI 出口满载、恢复服务不可用等类型和公开错误码，其已知短暂退避可继续生效 |
| 保留图片的派发前证明 | `ea5087ab5b` 校验整个请求的限流拒绝，`ad07bede6c` 处理上游是否已经执行的不确定性，`42fbbdef1d` 只在可信图服明确拒绝派发时按专用提示在同一调度器最多再试一次。三者均保留。私有 `WebImageRetryAfter`、防重复生成、部分交付、退款与归属按原协议；不得用客户端限流响应头推断可重放。官方文本连接重置重试也不能进入图片、有副作用的工具或已派发不明的路径 |
| 融合文本首输出前的重试 | 复用官方 reset/EOF 分类和单次同账号重试，复用 KKAI 120 秒首个有效输出与最多 11 次真实派发预算。`doOpenAIUpstream` 是计数入口，第二次网络请求也必须经过它。已提交语义输出、客户端取消、请求体不可重建、插件报告已发送均不重放；只有 keepalive 不等于语义输出。覆盖嵌套切号循环、超时、两次尝试的响应体/定时器释放及账务。即便首字节未到客户端，上游仍可能已计费，这是官方文本重试的实际代价 |
| 融合 WS 续接与安全返回 | 用官方 WS 字符串 input 规范化及 64 MiB/连接、512 MiB/进程历史限额；保留 KKAI 原生 STATE、上一 response 与出口绑定、跨账号完整历史条件、客户端首帧时机与用量。超限按协议结束并提示发送完整输入，成功、取消、断开及回放异常均释放预留。HTTP JSON、SSE、原生 WS、WS→HTTP 都应向客户端隐藏安全审查内部详情，同时保留内侧脱敏证据和有效响应绑定 |
| 退休 Antigravity 导入的空 extra | 逐个 refresh token 调用官方 `buildAntigravityExtra()`，由 `withUpstreamRequestIdHeader` 合并。继续走 KKAI `createAccountWithEgress`。该方法对普通 Antigravity 补齐 proxy/concurrency，仅对 OpenAI OAuth 写出口池；避免在表单中另写一套。隔离候选已验证两种创建语义 |
| 风控与管理端 | 接入官方管理员排除账户配置、账号查询与同步审核快速路径。升级默认保留现有策略、排除列表不自动填充。配置了排除项时按实际选中账号执行适用的内容审核；重选、WS 下一轮重新核对，拦截时释放持有的 slot 一次。官方明确 RPM、预占额度等既有占用不会因这次拦截自动冲正。保留 KKAI 有签名的 NewAPI 归属、图片拒绝证据、仅留证与处罚的区分。Prompt Audit 与 legacy 内容审核是不同策略；以运行行为分别验证协议范围 |
| 继续保留的生产能力 | 账户出口池与租约、Spark 影子、429 恢复、会话条件绑定/删除、可信身份、TTFT、按实际模型和 tier 计费、图片失败及退款幂等、迁移契约和容器入口。本次官方变动没有提供等价替代。此前退休的主动 STATE 票据、五小时暖机、分组调度覆盖、整段流式缓存及出口池 shadow 预演维持退役，保留已有历史输入过滤与账本 |

## 15 个文本冲突的落点

下表按实际冲突文件分组。另 35 个共同路径虽然能自动合并，仍须检验其行为与调用方。具体路径、三方模式和 blob 均见随附清单。

| 文件 | 实施决定 |
|---|---|
| `backend/cmd/server/VERSION` | 取官方 0.2.27。共同基线 tag 中该文件为 0.2.25，fork 已补到 0.2.26 |
| `handler/batch_image_handler.go` | 预演留下审核 helper 和 service hook，却在 Submit 中缺挂接。实现按实际账号检查适用的内容审核，同时保留既有 Prompt Audit 的入口范围；明确在提交、占用或转发的哪一步执行。覆盖同一幂等键重试、被拒后未创建新任务、释放路径。同步核对 image task、embeddings、alpha search 的适用范围，避免出现无调用的检查 |
| `handler/no_account_error.go`、`handler/openai_gateway_handler.go` | 单一最终状态/头写入，保留类型化错误和“已耗尽”诊断。检查状态已提交、上游过载、已知恢复时间、图片专用容量错误 |
| `handler/openai_gateway_count_tokens.go`、`handler/openai_images.go` | 将选号后审核放在最终会派发的账号上。CountTokens 两条协议保持 KKAI 并发和重新选号，图片先排除不符合该次重试的调度账号，再校验实际账号；跳过、拦截、取消时各自只释放一次 |
| `handler/openai_gateway_handler_test.go`、`service/content_moderation_cyber_test.go` | 同时保留新增账号查询 repo 桩和 WS busy 不排队的回归。缓存 TTL 测试提供真实需要的桩，改时钟/TTL 前停止后台 worker |
| `handler/openai_page_context.go`、`handler/security_audit_errors.go` | 按上表融合通用上下文与真实工具保护。响应序列化依协议处理已提交和未提交两种状态；仅向客户端输出公开字段 |
| `service/openai_gateway_response_handling.go` | 从 KKAI 已收集的 usage 和首输出状态构造返回值，保留官方识别断流所需的标志。让 forward 层独占一次重试决定 |
| `service/openai_ws_forwarder_ingress.go`、`service/openai_ws_forwarder_v2.go` | 三种历史（当前连接、HTTP bridge、换账号）按各自的完整性和限额处理。共享切片按官方规则去重计费；检查缩容失败、跨出口续接与无缓存重连。对返回消息脱敏并保留合法响应 ID 绑定 |
| `frontend/.../CreateAccountModal.vue`、`CreateAccountModal.spec.ts` | 采用官方 Antigravity extra，并由既有创建函数组装最终 payload。测试桩保留 OAuth 状态、授权 URL 事件、refresh token 与 Codex 导入事件；已在隔离副本验证 |

## 随官方接入的更新与兼容性

- **计费。** Gemini 4 Argon/Carbon 官方标准价改为输入 $4、输出 $20、缓存读取 $0.20 / 百万 token。核对代码 fallback、资源价格表、渠道实际模型映射和现有自定义价优先级；选相同用量对账，不回写历史账单。Antigravity 保留历史中间的 system 消息，缓存读取量及费用构成可能变化。OpenAI 手动重置优先消耗最早到期的重置卡；自动重置和 Spark 配额保持各自语义。
- **调度与路由。** Redis 的完整账号和精简快照先批量比较，跳过无变化项仍须返回成员 ID；旧平台切换时使原 bucket 失效，读取失败沿用全量写。覆盖跨实例刷新、Grok 订阅等级、KKAI 出口和影子账号字段。OpenAI API Key 的 Chat Completions 可选 `X-Session-ID` 使用按 API Key 隔离的值；核验不同 key 的同名会话与关闭时的出站头。
- **协议与目录。** 接收 thinking 预算上调、Gemini Vertex schema 兼容、Alpha Search 可切号的 400、Tavily Bearer 鉴权与可读错误、Codex 模型 ETag 与 response metadata 一致。分组保留隐藏自动模式默认关闭；启用后按实际选中模型计费。对输出已提交的请求，保留终态和去重约束。
- **前端与配置。** 采用账号自动停调阈值的创建/编辑配置、请求切换时的用量隔离、Excel 图片费用数值列、Antigravity 定价映射及 Codex config.toml 模板更新。模板的 sandbox 网络设置仅影响生成的客户端示例。官方 Compose 的 Antigravity 转发地址及 429 冷却环境项供对应部署使用；KKAI 的生产配置仍由基础设施控制器管理。
- **依赖与数据。** Go 依赖 `golang.org/x/image` 从 v0.41.0 升到 v0.45.0。预演树与 KKAI 基线的 `backend/migrations`、Ent、迁移校验/runner、Dockerfile 和前端 pnpm lock 均一致。预计沿用现有 325 项迁移契约。正式候选仍须以 exact binary 对账；若与当时生产账本不符，暂停发布并独立处理。[上次镜像及迁移摘要](../../kkai-infra-warmup/artifacts/sub2api/v0.2.26-kkai-image-capacity-42fbbdef1d/build-stage-summary.json)

## 实施与放行顺序

1. 获取正式 tag 后核对 commit、tree 和共同祖先；再次检查 v0.2.26 release 分支头与最新发布记录，若发生新热修，将新增差异计入同一张表。以正式 tag 为第一父，对已核准的 fork SHA 执行一次有两父的合并；保留可审阅的正常提交历史。
2. 先合并账号错误、派发预算、审核与图片证明，再处理 WS 历史、上下文、前端和定价。复查无冲突的调用者，尤其是 `openai_gateway_forward.go`、`scheduler_cache.go`、`openai_ws_http_bridge.go`、`security_audit_helper.go`。对照 734 行清单核对实际改删。完成后检查两个父提交、冲突标记、`git diff --cached --check` 与 `git archive`。
3. 正式候选执行 handler/service/repository 定向测试。覆盖同号 reset 一次和总预算、已输出后断开、图片可信容量拒绝和未知交付、审核重选与 slot 释放、HTTP/SSE/WS 脱敏、桌面上下文和完整 heartbeat、WS 两种限额与绑定、账单对照。Redis 用真实本地实例验证未变不写与失效，涉及账本的检查用本地 PG；前端覆盖账号创建/编辑、风控、分组、用量。按手册完成构建与二进制迁移契约验证后再决定发布。
4. 后续建议发布范围为 `both`。文本角色实际执行重试、协议桥接和 websocket 修改，图片角色实际执行选号后审核与重试、错误序列化。执行时重新发现各角色 active/rollback，Mac 构建并以不可变标签上传。按 10% → 50% → 100% → complete 逐级审阅，保留上一版本两角色独立回滚；即时、延迟、清理后核对实际路由、自然错误和回滚资产。重点比较重复派发/退款、流内失败、429/503 和计费。真实文本、生图、编辑由用户自行验收。

## 已执行的预演核验

只在临时隔离仓库写入预演对象；以下 `official_preview` 代表具有官方同一棵树的临时提交，`merged_tree` 为上文原始预演树。正式合并使用真实 tag。前端只在隔离副本解了两个相关冲突。后端运行的是不依赖未解冲突的包。没有运行仓库全量测试、最终网关编译、生产镜像或生产请求。

```sh
git merge-base --is-ancestor d640a9f89 42fbbdef1
git merge-tree --write-tree --name-only --no-messages --merge-base=9494105c7e350937a61bd78b3f913a5a10867f58 "$official_preview" 42fbbdef1d7876f9ee316304374aeb39751a7902
git diff --exit-code 42fbbdef1 "$merged_tree" -- backend/migrations backend/internal/repository/migration_contract.go backend/internal/repository/migrations_runner.go backend/ent Dockerfile frontend/pnpm-lock.yaml
GOTOOLCHAIN=local GOPROXY=off go -C preview/backend test -tags=unit ./internal/pkg/apicompat ./internal/pkg/websearch -run '^Test(ResponsesToAnthropicRequestKeepsMaxTokensAboveThinkingBudget|ResponsesToAnthropicRequestLeavesMaxTokensWithoutEnabledThinking|EnsureMaxTokensAboveThinkingBudgetIgnoresNonEnabledThinking|TavilyProvider_Search_(SendsBearerAuth|ReportsUpstreamStatus))$' -v -count=1 -timeout=45s
# 在隔离副本 preview/frontend 下
pnpm exec vitest run --no-cache src/components/account/__tests__/CreateAccountModal.spec.ts src/components/admin/__tests__/RiskControlExcludedAccountsSelector.spec.ts src/views/admin/__tests__/GroupsView.codexManifest.spec.ts
```

祖先检查通过。三方预演按预期报告 15 个冲突，指定迁移/生成物/构建输入对照无差异。Go 两个包共 5 个顶层用例通过；前端三个文件分别通过 67、2、1 项，共 70 项。核心网关、Redis/PG 和两角色实际运行的结果留待正式候选验证。
