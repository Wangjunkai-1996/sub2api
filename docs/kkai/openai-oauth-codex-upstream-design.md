# OpenAI OAuth 账号的 Codex 上游转发方案

方案定稿 · 2026-12-05 · 供 Sub2API 开发负责人编制开发文档和验收用例。

基线为本地 `release/v0.2.24-kkai` 已提交版本 `e5517b6cb1b1d58d37ef3ed4ef790bc48e638806`。本文确定产品行为、架构取舍和交付判据。文中的场景是待开发验证的要求，尚无新功能的运行结果。

## 1. 要交付的行为

用户用 Codex 调 NewAPI，NewAPI 用渠道密钥调 Sub2，Sub2 使用已获授权的 ChatGPT OAuth 账号访问 OpenAI。管理员在「系统设置 → 功能开关」统一控制「Codex 上游转发（OpenAI OAuth）」，默认开启。所有符合条件的已有和新增账号自动适用。NewAPI 仍可用 HTTP POST 提交请求、用 SSE 收流或接收单个 JSON。Sub2 对这些 HTTP 请求和原生 WS Responses 请求都优先使用上游 Responses WSv2。

参考顺序如下。

1. 以官方 Codex 固定提交 `582e5f8ff3e086b733c1cc86db690fb0cd30bae9` 为协议基准。关注 Responses WSv2、适用的预热、连接与增量状态复用、回退生命周期。鉴权归属变化时官方客户端丢弃旧连接和增量状态。对照锚点为 [官方客户端会话生命周期](https://github.com/openai/codex/blob/582e5f8ff3e086b733c1cc86db690fb0cd30bae9/codex-rs/core/src/client.rs#L11)、[增量输入选择](https://github.com/openai/codex/blob/582e5f8ff3e086b733c1cc86db690fb0cd30bae9/codex-rs/core/src/client.rs#L2571) 和 [流式传输选择](https://github.com/openai/codex/blob/582e5f8ff3e086b733c1cc86db690fb0cd30bae9/codex-rs/core/src/client.rs#L2872)。
2. vm2api `v1.5.119`（`de5dd6a`）证明了控制面可以独立选择入站和上游传输。其公开部分给内核的默认选项是 `prefer_websocket`。实际拨号内核以私有二进制发布，逐帧对照须使用官方公开基准。[vm2api 传输配置](https://github.com/dofastted/vm2api/blob/de5dd6a2f7c7d7ca3d01ccda6937cc47a4548e5b/src/lib/protocol/codex-route.mjs#L14) · [内核交付边界](https://github.com/dofastted/vm2api/blob/de5dd6a2f7c7d7ca3d01ccda6937cc47a4548e5b/docs/BUILD.md#L23)
3. 采用 Sub2 自己的 OAuth、出口、WS 连接池和 Responses 输出逻辑。选择改造现有 Go 转发层，可复用业务准入、取消及记账链路，也能对真实发送点做定向验证。验收依据是请求和回合的协议行为；客户端指纹和上游对客户端身份的判定不在功能目标内。[现有转发入口](../../backend/internal/service/openai_gateway_forward.go) · [现有 WSv2 转发器](../../backend/internal/service/openai_ws_forwarder_v2.go)

## 2. 系统开关、优先级和生效时间

系统设置表保存一个布尔值。新安装与旧库升级时，确认缺键即取 `true`。管理员保存的 `false` 在重启和升级后持续有效，旧版管理端或局部更新省略此字段时保留已存值。读取设置失败须与确认缺键区分，避免原已关闭的实例因读取异常自动开启。无需逐账号回填，账号编辑、导入和批量更新也不写这个设置。可沿用「渠道监控」的开关位置和默认值读写方式。[功能开关页](../../frontend/src/views/admin/SettingsView.vue#L7157) · [系统设置读取](../../backend/internal/service/setting_parse.go#L810) · [设置持久化](../../backend/internal/service/setting_update.go#L417)

| 条件 | 新回合的处理 |
|---|---|
| 系统开关关闭 | 交给 Sub2 原有转发逻辑。HTTP 和原生 WS 入口按各自旧配置工作，原账号 WS mode 配置继续有效。 |
| 系统开关开启，标准 Responses 请求使用 ChatGPT OAuth 凭据，且满足下述传输约束 | 优先使用上游 WSv2。普通 HTTP 在既有选中账号上决定传输，按 HTTP 鉴权和计量。原生 WS 的选前能力过滤也识别该策略，按轮处理。既有分组、容量和出口准入继续生效。账号旧 WS mode 为 `off` 也能使用新策略，无需管理员逐个开启。 |
| 非 OpenAI 平台、API key、setup-token、PAT 或 Agent Identity | 使用对应的原有路径。影子账号须解析真实凭据提供方后判定。 |
| 全局强制 HTTP、禁用 WS / OAuth WS / WSv2，或账号明确强制 HTTP | 这些限制优先于新策略。按现有约束选择允许的路径，记录实际原因。 |
| 已绑定接管该请求的 HTTP 插件，或配置要求原样 HTTP 透传 | 请求继续经过指定插件或透传路径，包括其校验与出口限制。同一系统中的其他合格账号仍可使用新策略。 |

管理端回显系统设置，转发记录反映单次请求实际采用的传输与原因。变更须传播到各服务实例，在新逻辑回合开始时取生效值。已开始的回合按原决定收尾、记账。已连接的入站 WS 在下一轮创建前重新判断，必要时提示重连。无论是关闭开关还是遇到传输限制，复用连接和父响应都须校验归属与兼容性，无法安全续接时返回明确的续接错误。[账号及凭据类型](../../backend/internal/service/account.go) · [现有模式解析](../../backend/internal/service/openai_ws_protocol_resolver.go) · [插件优先级](../../backend/internal/service/openai_ws_forwarder_ingress.go)

本次面向标准 Responses 推理的 POST、对应 GET Upgrade 和项目中同语义的路由别名，涵盖正文、推理事件和工具回合。Chat Completions、独立图片接口、compact（含复用 Responses 路径的压缩语义）及其他专项 API 用各自原策略。普通 Responses 流中出现工具、拒绝、失败或不完整终态均需正确交付。开发文档须按路由和请求语义识别边界，不能只匹配路径字符串。[公开路由](../../backend/internal/server/routes/gateway.go) · [HTTP 和 WS 的入口判断](../../backend/internal/handler/openai_gateway_handler.go)

## 3. 会话怎样经过 NewAPI

`Codex → NewAPI → Sub2 的 HTTP 或 WS 入口 → 核对调用者和会话 → 为选中 OAuth 账号建立或复用上游 Responses 连接 → 按入站协议交付`。

**第一个回合。** 查验下游调用权限与已选账号的凭据、出口、WS 能力。对有资格的请求优先建立 WSv2。与固定官方版本对照何时做一次尽力而为的 `generate=false` 预热、何时等待预热完成并利用其响应锚点发送真正的 `response.create`。预热占用连接尝试预算，不能被算成用户收到一次回答。实际推理必须经过业务发送预算。已建立可用回合时避免重复预热。[基线预热实现](../../backend/internal/service/openai_ws_forwarder_support.go) · [请求预算](../../backend/internal/service/openai_retry_budget.go)

**后续回合。** 保存已确认响应的归属、父响应、上游账号、出口以及恢复所需的最小状态。鉴权主体或出口变化时作废不再适用的连接和续接状态。区分同一连接的复用、同一逻辑会话的识别、以及历史可安全裁剪三个判断。只有同一受权分支、上轮已确认完成且输入与影响续接的设置满足官方增量条件时，才发送正确父响应 ID 和新增项。新输入改变了旧历史或指令时，在有完整可执行输入的前提下发完整请求。两个并行请求都指向父 A 时，B 和 C 应各自承接 A。重连、进程重启或多实例切换不能令迟到的 B 覆盖 C 的父状态。[执行作用域](../../backend/internal/service/openai_ws_execution_scope.go) · [响应路由](../../backend/internal/service/openai_response_routing.go)

**身份与共用渠道密钥。** NewAPI 会使用渠道密钥访问 Sub2。已验签的 NewAPI 来源和终端用户可用于界定归属，再以明确的线程、会话或已授权的前序响应关联回合。不能仅凭渠道密钥、内容相似、缓存键或客户端自报用户 ID 推断共用渠道中两次 POST 属于一人。对直连 Sub2 的已认证用户，兼容同组同用户多 key 既有的响应归属规则。通过受信的服务端接入配置识别共用渠道。该渠道没有提供终端归属时，只接受无跨请求引用、可独立执行的完整输入。验签失败沿用现有拒绝逻辑。先判断引用是否属于调用者，提供完整历史也不能授权读取他人的响应。单个已认证 WS 内的连接内引用与跨连接恢复分别校验。[NewAPI 验签](../../backend/internal/server/middleware/newapi_attribution.go) · [HTTP 响应归属](../../backend/internal/service/openai_gateway_response_handling.go)

**集成依赖。** Sub2 有验签入口，NewAPI 的渠道密钥和头转发由适配器分别处理。仅从代码不能证明服务现场实际传了哪些字段。开发阶段先用本地 NewAPI 适配器与 Sub2 的实际入口验证 POST 和 WS 是否带来可区分两个终端用户、两条线程或分支的受信信息。若缺字段，开发文档应列明丢失环节、对可信归属所需的最小 NewAPI 配合和可独立执行的请求。当前 NewAPI 源码对照基线为 `production/kkrich@5cdd458b9`，入口在 `router/relay-router.go`，出站在 `relay/channel/newapi/adaptor.go` 与 `relay/responses_websocket.go`。

## 4. 续接、工具及故障

- **显式续接。** 系统开关开启后，带 `previous_response_id` 的标准 POST 在账号、传输和归属均符合条件时可走上游 WS。先校验可见性，再解析账号、出口和分支。合法父响应可独立关联，不强制要求客户端额外提供 session ID。父响应已授权且可用时，只提交增量即可正常续接。父状态不可恢复时，有已授权且可独立执行的完整历史才允许重建，否则返回可识别的续接错误。输入“订单号是多少”不能通过删除父 ID 变成一条成功的新问题。[现行 HTTP 限制](../../backend/internal/handler/openai_gateway_handler.go) · [现行重试分支](../../backend/internal/service/openai_gateway_forward.go)
- **工具回合。** 保持工具事件顺序、参数增量及 `call_id`。一次发出两个并行调用，后续同一条创建请求可以逆序提交两项结果。两条 POST 若引用同一父响应，按两个分支分别处理。若第二条延续第一条，须沿第一条返回的新父响应逐轮校验。重建时逐项验证所依赖的调用及结果，仍引用旧上下文的 `item_reference` 需要能解析。一个已交付的工具调用只能交付一次。客户端负责执行的工具与可能在上游执行的工具，都要纳入重发判断。[工具续接判断](../../backend/internal/service/openai_tool_continuation.go)
- **切换到 HTTP。** 同时判断“上游是否可能执行”和“下游是否收到不可重放的输出”。拨号、握手阶段明确未发送业务创建帧，且有足够输入、预算和有效下游连接时，可按官方传输策略回退 HTTP，并记录原因。触发回退的逻辑会话在剩余生命周期沿用 HTTP，新会话独立决定。没有可靠会话归属时，回退只属于当前独立请求。短写、写超时、成功写出后首个事件前断线，都可能已经执行；此时结束本轮并报告状态不确定，不再向同号、其他号或另一种传输自动发送这一轮。明确的业务拒绝、鉴权失效、额度限制仍由对应既有语义处理。[WS 发送点](../../backend/internal/service/openai_ws_forwarder_v2.go) · [现行重连判断](../../backend/internal/service/openai_gateway_service.go)
- **交付与取消。** 在可重放阶段暂存尝试专属前导帧。保活、首个字节、首个有意义的事件和首次给客户端的正文或工具分别处理。提交后中断，按入站协议结束并保留部分用量；用户取消后停止新发送，已发送的请求在有限时间内收尾，再释放连接和出口。已损坏或结果不明的连接不能回池供另一请求续用。

## 5. 用户可见输出和记账

HTTP 流式响应保留 Responses 的具名 SSE 事件、数据、顺序和终态。HTTP 非流式返回完整 JSON，包括只能从增量事件重建的正文与工具输出。保留现有 HTTP 接口的错误状态、字段还原、计时及取消语义。WS 客户端按 Responses WS 返回帧。测试既覆盖正常完成，也覆盖拒绝、`response.failed`、`incomplete` 和缺失终态的断流。现有 WS 适配器写出 SSE 时仅拼 `data:`；非流式分支直接提取终态响应。接入之前需与 HTTP 端已有输出重建能力逐项对齐。[WS 输出](../../backend/internal/service/openai_ws_forwarder_v2.go) · [HTTP 响应处理](../../backend/internal/service/openai_gateway_response_handling.go)

HTTP 沿用原有渠道 API key 和下游逻辑请求 ID 结算，原生 WS 沿用逐轮结算规则。桥接后的上游响应 ID 用于关联尝试。一次逻辑回合使用一个下游结算标识，账号扣费、余额或订阅与使用记录须能对应。分别记录下游 HTTP JSON / HTTP SSE / WS、实际出站 HTTP / WS、业务发送尝试、是否复用、回退原因、上游发送状态、首次有效输出和终态。预热、失败尝试与计费各自有明确归属；取消后取到的有效或部分用量沿既有结算政策收尾。不从相同握手头重复生成“刚刚采到”的额度。遥测使用脱敏关联，不记录 OAuth 密钥、原始请求或用户正文。[用量归集](../../backend/internal/service/openai_gateway_usage.go) · [历史请求类型](../../backend/internal/service/usage_log.go) · [计费去重](../../backend/internal/repository/usage_billing_repo.go)

## 6. 交付验收矩阵

开发阶段以固定官方版本与可控 Responses 上游作为对照，记录合成会话的连接、帧、先后顺序、下游交付和结算。对照时固定输入、工具和配置，忽略服务端产生的无关随机值。通过实际 HTTP/WS handler 进入；再用 NewAPI 渠道适配器跑关键场景。仅检查配置名、HTTP 200 或单轮文本不构成验收。

| 场景 | 必须看到的结果 |
|---|---|
| 新装、旧库缺键、显式开启或关闭、更新其他设置、重启和升级 | 缺键与显式开启时，已有和新增的合格 OAuth 账号经 HTTP 或 WS 入站均能命中新策略，包括旧 WS mode 为 off 的账号。显式关闭后走原转发，旧版管理端保存其他字段、重启和升级均保留关闭值。 |
| 同组含普通 OAuth、强制 HTTP 账号、绑定插件账号及非目标凭据，另测全局禁用项、透传和 compact | 符合条件的请求按新策略转发。受约束的请求从原路径交付或返回对应错误，可从记录核对原因。专项接口及历史报表维持原语义。 |
| 同一任务分别经 HTTP POST 和 WS 入站 | 实际上游 WS 成功；两条入口各自交付原有格式。观察首次连接、适用的预热及真实创建帧。完整历史的下一轮在满足条件时发增量；修改历史后发送可独立执行的完整输入。 |
| SSE 具名事件及非流式终态 | 按事件名订阅能收到文本、工具、终态；终态 output 为空但此前已有可重建增量时，JSON 含实际答案。失败和中断不产生伪成功。 |
| 父 A 分出 B、C，响应只带父 ID；再模拟旧连接消失、实例重启 | 两个分支各自承接 A，未授权引用拒绝；有可信完整历史可重建，只有增量返回续接错误，无上下文串用。 |
| 两终端共用渠道密钥、同一用户两窗口并行、直连同用户多个 key | 验签用户、来源和分支分别隔离；缺少可信归属的共享渠道，仅接受无引用的独立完整输入。伪造签名及跨用户引用均被拒绝。 |
| 两个工具调用和相反顺序的结果，随后连接中断 | 原 call_id 对应正确结果，完整交付一次。缺历史或缺调用引用不会通过删除父 ID 静默重跑。 |
| 注入握手失败、部分写、已收创建帧但尚未返首帧、下游仅心跳、已出正文/工具、客户端取消 | 模拟上游分别断言业务执行次数。仅在可证安全的分支回退；所有尝试共享预算，已取消请求不产生新创建帧。有界释放连接与出口。 |
| 两次合格尝试后一轮成功；流中断；两轮复用连接期间另一路刷新额度 | 用同一逻辑标识重复提交结算回调，余额或订阅与用量记录只有一笔正常或部分结算，账单指纹无冲突。预热和握手失败的业务计费为零，HTTP 入口维持原报表分类。旧握手额度不会覆盖更新样本。 |
| 默认开启的版本上线、运行中关闭、新旧实例短期共存 | 新实例按已存开关值工作，缺键时默认开启。关闭后验证各实例的新回合均回到原策略，在途回合只收尾一次，同一入站 WS 的下一轮按原策略执行或收到明确的重连提示。跨版本切换和回滚时，将续接交给能验证归属和父状态的实例，或在发送前返回续接错误。 |

## 7. 评审决定与开发文档交接

协议评审将具名 SSE 和非流式输出重建列为兼容性验收。会话评审用同一父响应的并发分支、首帧前断线检验隔离和重放。计量评审保留原 HTTP 结算标识，逐次记录实际发送，并检验连接复用时的额度样本时效。三项结论均已纳入上表。

后续开发负责人应从实际开发基线重新核对以下内容，并在开发文档中给出落点。

1. 画出 HTTP POST、原生 WS、旧 WS 模式与新策略的实际分派顺序，标注透传提前返回、插件和出口租约、compact 判定、失败后的统一收尾。列出系统设置页、管理 API 和转发入口的改动，明确缺键默认值、旧客户端写入兼容性、各实例设置刷新时限及验证办法。
2. 写清续接状态的归属、可信信号来源、保留期限、分支并发更新和跨实例恢复。明确哪些状态存在连接上，哪些可重建，哪些必须返回错误。为已签名与缺少可信用户归属的 NewAPI 流量分别准备固定样例。
3. 以公开协议样例制定物理发送与下游交付的状态转换图，给出允许回退的证据、预算、幂等结算和部分用量处理。将上表每行映射到具体测试入口、模拟上游断言和差异记录。
4. 列出按入站类型观察实际出站、回退原因和续接错误的指标，以及系统开关关闭后的核验操作。由开发阶段报告协议对照与定向回归实测结果；生产发布另按现有 Sub2API 手册执行。原工作区在本方案基线之后的账号出口等改动，集成前需按最终目标分支复核。
