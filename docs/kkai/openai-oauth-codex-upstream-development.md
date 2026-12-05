# OpenAI OAuth 的 Codex 上游转发开发文档

定稿日期 2026-12-05。供 Sub2API 网关、协议、计量及测试开发使用。产品范围以[定稿方案](openai-oauth-codex-upstream-design.md)为准。

## 实现选择与代码版本

在现有 Go 网关中实现一个按逻辑回合生效的上游传输策略。NewAPI 可以继续向 Sub2 发送普通 HTTP Responses 请求。Sub2 处理合格的 ChatGPT OAuth 请求时，优先使用上游 Responses WebSocket v2，按客户端原有的 HTTP JSON、具名 SSE 或 WS 帧交付结果。保留现成的鉴权、出口和结算入口。新代码集中在传输决策、回合执行、响应归属和输出适配。开关放在「系统设置 → 功能开关」，默认开启。

| 输入 | 本文采用的证据 |
|---|---|
| Sub2 工作树 `e5517b6cb`（v0.2.24-kkai）及本地 `release/v0.2.27-kkai@da2c61c02` | 下文相对链接指向专用工作树。另以本地 v0.2.27 提交核对实现落点。它包含 Desktop HTTP 上下文、WS 字符串输入、桥接历史限额、审核和断线重试修复。实施目标若采用较新发布线，以对应版本函数及回归用例落地。原工作区未提交的账号出口变更仍须在集成时核对。 |
| NewAPI `production/kkrich@5cdd458b9` | 检查了渠道适配器的 POST、WS Upgrade 和归属签名。联调用实际启用的渠道适配器配本地可控服务，验证头、帧和经重试产生的实际创建次数。 |
| vm2api 桌面源码 `v1.5.119`（版本参考 `de5dd6a`） | Responses 路由为 native，公开控制面默认给内核 `prefer_websocket`，有效 WS 禁令会改为 `http`，每次内核请求带上该选择。真实 OpenAI 拨号内核以私有二进制发布。采用其入站和出站分别选择的做法，帧格式及回合行为另以官方可读实现为准。[路由](https://github.com/dofastted/vm2api/blob/de5dd6a2f7c7d7ca3d01ccda6937cc47a4548e5b/src/lib/protocol/codex-route.mjs#L14) · [逐请求传参](https://github.com/dofastted/vm2api/blob/de5dd6a2f7c7d7ca3d01ccda6937cc47a4548e5b/src/lib/transport/codex-kernel-supervisor.mjs#L305) · [内核说明](https://github.com/dofastted/vm2api/blob/de5dd6a2f7c7d7ca3d01ccda6937cc47a4548e5b/docs/BUILD.md#L23) |
| 官方 Codex `582e5f8ff3e086b733c1cc86db690fb0cd30bae9` | 固定该提交的 provider 能力判断、预热、请求属性和有序前缀比较、会话级 HTTP 回退。开发验收按这些可观察行为逐项比对，保留网关在归属或执行状态不确定时终止请求的约束。[能力判断](https://github.com/openai/codex/blob/582e5f8ff3e086b733c1cc86db690fb0cd30bae9/codex-rs/core/src/client.rs#L1435) · [增量比较](https://github.com/openai/codex/blob/582e5f8ff3e086b733c1cc86db690fb0cd30bae9/codex-rs/core/src/client.rs#L1838) · [预热](https://github.com/openai/codex/blob/582e5f8ff3e086b733c1cc86db690fb0cd30bae9/codex-rs/core/src/client.rs#L2807) |

一次 HTTP 回合的顺序为 `NewAPI POST → Sub2 验证请求与父响应归属 → 选中 OAuth 账号并检查出口 → 获取连接并创建上游响应 → 返回 SSE 或 JSON → 结算`。原生 WS 在握手时确认调用方，在每个创建帧复查该回合的权限和传输策略。两种入口共用实际发送与确认终态的代码。

## 系统设置与生效边界

**配置契约。** 在「系统设置 → 功能开关」增加「Codex 上游转发（OpenAI OAuth）」。使用唯一持久键和管理 API 字段 `openai_oauth_codex_upstream_enabled`，存入现有 settings 表。新装初始化为 `true`。升级前未创建该键的库取 `true`。显式 `false` 保持关闭。账号创建、影子账号生成、导入、批量更新和单账号编辑均不写这个键。管理端可显示“优先使用 Responses WebSocket，实际传输受插件、账号和全局配置约束”。

| 改动位置 | 开发动作 |
|---|---|
| 服务设置 | 在 `backend/internal/service/domain_constants.go` 增加键，`settings_view.go` 的管理 `SystemSettings` 加 bool，`setting_parse.go` 的 `InitializeDefaultSettings` 和 `parseSettings` 对齐缺键默认，`setting_update.go` 的 `buildSystemSettingsUpdates` 用 `strconv.FormatBool` 编码。已有键只接受持久值 true、false。无效存值按关闭解析并记录配置异常，管理 GET 仍可读取其他设置。显式保存合法布尔值即可修复。读取整表失败沿 `GetAllSettings` 原错误处理。 |
| 管理 API | 扩展管理 `handler/dto/settings.go`、`handler/admin/setting_handler.go` 的 GET 回显、`setting_handler_update.go` 的 PUT 与更新后回显、`setting_handler_audit.go` 的字段变更记录。PUT 使用值类型 bool，使 `buildSettingKeyByJSONName` 自动登记该键。`omittedSettingKeys(sentFields)` 和 `UpdateSettingsWithAuthSourceDefaultsOmitting` 在持久化前移除未提供的键。在已有 sentFields 原始 JSON 中校验该键只接受 true/false，显式 null、字符串或数字返回 400。缺字段时审计和回显使用存储值或成功写入后的重读结果。旧管理端与新管理端并发更新不同字段，也不能把 false 覆回 true。 |
| 管理前端 | `frontend/src/api/admin/settings.ts` 的读类型加 bool、更新类型加可选 bool。在 `frontend/src/views/admin/SettingsView.vue` 的 features 标签使用现有 Toggle，补齐初始化、读取和保存，以及中英 `admin/settings.ts` 文案。成功读取设置后显示服务端真值，失败沿页面错误状态处理。该开关仅供管理员设置与网关读取。 |
| 服务注入 | `service.ProvideConfiguredOpenAIGatewayService` 已将现有 `*SettingService` 交给 `NewOpenAIGatewayService`。通过 `s.settingService` 访问专用单键读取方法。当前 `backend/cmd/server/wire_gen.go` 已连接依赖。 |

**多实例传播。** 首版在可能命中新策略的每个逻辑回合开始时，从同一设置数据库直读这个键一次。使用 `SettingRepository.GetValue` 和调用者上下文。仅当 `errors.Is(err, ErrSettingNotFound)` 时使用缺键默认。其他存储错误或未注入设置服务时，本轮按原策略并记原因 `setting_unavailable`。旧路径也要先执行下文的共享渠道与新父响应授权检查，独立输入走隔离的原路径。当前回合需要只有新策略才支持的父状态时，在发业务帧前返回可重试的会话状态不可用错误。显式关闭走原策略，父状态不兼容则返回续接错误。记录错误类型与请求关联，管理端读取失败不显示“启用”。一次回合把读取结果沿请求传到选号、派发及重试。后续物理拨号、候选枚举和流内事件不重复查库。写事务提交后才开始读的回合立即见新值，无跨进程广播、定时器或 TTL 等待。在途回合按已冻结的值完成。容量验证以每个符合范围的新逻辑回合一次索引查询计入 DB 开销。[设置仓库](../../backend/internal/repository/setting_repo.go#L49) · [部分更新](../../backend/internal/service/setting_update.go#L62) · [Wire](../../backend/internal/service/wire.go#L891)

## 入站分类、选号与实际出站

在公开 handler 确认请求语义后生成本回合的传输决策输入。HTTP 保留 `setOpenAIClientTransportHTTP`，原生 Upgrade 保留相应 WS 标记。设置值在一次回合内冻结，账号和出口在每次选号后按实际值重新评估。一次失败转选另一账号也须检查该账号的插件绑定和凭据来源。

| 决策顺序 | 结果与实现位置 |
|---|---|
| 1. 确认请求语义 | 普通 Responses POST 和原生 Responses WS 的 `response.create` 可进入新策略。HTTP 先运行 `normalizeOpenAIResponsesCompactRequest`，复用 `IsOpenAIResponsesCompactPath`、`isOpenAIRemoteCompactionV2Request` 识别显式 compact、body 触发的 unary compact 与裸路径 native v2 压缩。原生 WS 也要在每个创建帧上按同一套语义识别。同一路径内的专项请求沿原处理链。路由别名以实际绑定到 handler 的路由为准。Chat Completions、独立 Images、Realtime/Live、模型列表和 Messages 的内部兼容转换均由原入口处理。普通 Responses 内合法工具调用可随其所属回合继续。 |
| 2. 保留高优先级约束 | 系统开关关闭/读取异常→原链。平台非 OpenAI、API key、setup-token、PAT、Agent Identity→原链。对影子账号使用 `resolveCredentialAccount` 分类，同时保留被选账号的调度、并发、出口及记账身份。父凭据缺失或解析失败沿既有错误处理。存在全局 `ForceHTTP`、WS／OAuth WS／WSv2 禁令、账号强制 HTTP、必须原样 HTTP 透传或命中 `ShouldRouteOpenAIOAuth` 等硬约束时，按对应约束处理。插件的 HTTP 请求由 `doOpenAIUpstream` 调用插件，插件型 WS 沿原 HTTP bridge。现有必须使用 HTTP 的请求形态同样保留其限制。多项同时命中时先记录实际生效的拒绝理由。 |
| 3. 合格账号选择 WSv2 | 仅上一行全部通过且为标准 Responses 时，返回本回合上游 `OpenAIUpstreamTransportResponsesWebsocketV2`（值 `responses_websockets_v2`）。已有旧 WS mode 的默认/显式 off 不额外阻止这项系统策略。旧的大包 HTTP bridge 阈值属于原路由策略。新策略按真实上游帧和资源限额决定是否能安全走 WS，超过硬限制只能在发送前有完整输入时转允许的 HTTP，或返回可识别的超限错误。账号并发、容量、组模型权限和可用出口照常校验。系统开关不改写任何旧账号字段。上游拒绝或连接失败由会话与重试规则处理，传输决策只表达本次实际选择。 |
| 4. 原生 WS 后续回合 | 首帧在握手后选号之前读取设置并冻结。续帧复用 `BeforeRequest` 的逐创建入口，覆盖 native、旧 WS passthrough 和 bridge 三种循环。沿用 `BeforeTurn` 的权限、配额和计费检查。开关、实际凭据或约束改变使旧会话执行模式不兼容时，先校验是否可按新模式无损接续。否则在下一创建帧的任何上游发送前结束该连接并明确提示重连。已知父状态失效或无归属时返回对应续接错误。 |

**HTTP 入口。** 在 `OpenAIGatewayHandler.Responses` 完成 compact 分类后，将新策略的范围及设置快照传入 `OpenAIGatewayService.Forward`。后者接收已选账号，复用现有 resolver 的硬约束，单独处理“合格 OAuth + 普通 POST”的策略覆盖。其他 HTTP 请求继续走 `resolveOpenAIWSDecisionByClientTransport`。保留 `IsOpenAIPassthroughEnabled` 的早返回顺序和报表入站标识。已有 `previous_response_id` 的归属检查优先。在原“HTTP 续接只选 API key”过滤处，增加已授权父状态真实所属账号可按本回合策略用 WSv2 续接的分支。不抹去父 ID，不因读不到父状态而选一个新账号执行。[HTTP 入口](../../backend/internal/handler/openai_gateway_handler.go#L396) · [账号过滤](../../backend/internal/handler/openai_gateway_handler.go#L802) · [出站决策](../../backend/internal/service/openai_gateway_forward.go#L113)

**原生 WS 入口。** 首帧当前使用 `OpenAIUpstreamTransportResponsesWebsocketV2Ingress` 做选前过滤。把本回合范围和开关快照送入 `defaultOpenAIAccountScheduler.isAccountTransportCompatible` 及服务侧 `isOpenAIAccountTransportCompatible` 一组调用点，覆盖 sticky、普通候选及最终复核。将符合该系统策略的旧 off 账号纳入标准 Responses WS 候选，保留原有可用的插件与 HTTP bridge 候选。发送前最终检查复用同一判定与父凭据解析，每个回合为该账号固定一次有效决策。复用 `ProxyResponsesWebSocketFromClient` 现有 hooks，把本决策带到 `openai_ws_forwarder_ingress.go` 的 mode 分派。只在确定凭据与约束合格时增加 WS 候选资格，候选所需父凭据应有界批量加载或复用已有快照。父凭据暂时未知不授予额外资格，插件不可用沿用原插件错误处理。仅配置旧入口 mode（含 http_bridge）时，合格账号在新模式按系统策略决定上游。实际生效的协议硬限制仍优先。若开关关闭，则原 WS mode 的合法 off、passthrough、ctx_pool、http_bridge 语义继续生效。已建立连接、设置后来打开也须在下一次创建时服从同一规则。[选前能力](../../backend/internal/service/openai_account_scheduler.go#L3298) · [WS 分派](../../backend/internal/service/openai_ws_forwarder_ingress.go#L131) · [逐回合 hooks](../../backend/internal/handler/openai_gateway_handler.go#L3273)

**定向验收。** 扩展现有设置部分更新测试、`SettingsView.spec.ts`、`openai_ws_protocol_resolver_test.go`、`openai_client_transport_test.go` 和真实 POST／Upgrade handler 测试。以同一数据库、两个独立 SettingService 与网关实例验证设置生效。分别断言管理回显、实际发出的 HTTP/WS 请求数和换号后的策略原因。

1. 覆盖新装、缺键升级、显式 false、未提供字段、显式 null、并发更新其他字段、重启。数据库在已保存 false 后读取失败，实例不得启用新路径。管理 API 成功保存 false 后，两实例下一回合都读到 false。在途流正常完成。
2. 分别以旧 mode off 的普通 OAuth、影子 OAuth、父账号 PAT/Agent Identity、普通 API key、绑定 HTTP 插件、强制 HTTP、disabled WSv2 与原样 HTTP 透传账号做 POST/Upgrade。记录真实上游及拒绝原因。计数确认插件请求到达插件、插件约束生效，非目标请求均走基线路径。
3. 同一条 WS 连续发送两个创建帧，在两帧间开关双向切换。确认下一帧重新决策、首轮只结算一次。标准路径、支持的别名、两种 compact、独立图片/Chat 及对应入站计量分别与基线对照。共用渠道的父响应归属与异常中断按后续章节的验收执行。

**适配本地 v0.2.27。** 比较 `e5517b6cb..da2c61c02`，上表所用设置解析、写入、省略键保护、WS 协议 resolver 和调度兼容检查均未变。该版本已加入选号后的 `rejectSelectedAccountIfModerated`、WS 的 `checkSelectedAccountModeration` 和重选后的 `resetWSRetryAccountModeration`。实现时将上游派发置于这些现有准入检查之后，覆盖首次选号与重选，遭拒的尝试不得发起预热或业务请求。该版本 WS bridge 增加 `ResponsesWSBridgeHistoryLimit` 和 `NewResponsesWSBridgeHistoryCloseError`，切换模式后的续接应服从现有历史容量和工具调用覆盖检查。HTTP 原转发还新增 `openAIUpstreamResetRetryAllowed` 的同号重试，桥接进入 HTTP 后须带上共享业务发送预算及发送状态，避免旧分支将“下游尚无输出”独自作为再次发送的证明。对应定向用例用已封锁候选、多账号重选和“连接被重置但上游已收到创建帧”验证实际发送次数。以上为本地提交差异，运行态版本须单独确认。

## 会话归属、NewAPI 接入与多实例续接

### 调用链和接入配置

NewAPI `production/kkrich@5cdd458b9` 的 `relay/channel/newapi/adaptor.go` 用渠道密钥构造发往 Sub2 的 Authorization。HTTP 的 `relay/channel/api_request.go` 在应用渠道 header override 后执行 `applyInternalAttributionHeaders`。`relay/responses_websocket.go:371` 的首次出站握手经 `DoWssRequest`，由同一包的 `applyInternalAttributionHeadersForURL` 对 GET 目标签名。WS 后续回合沿已认证连接处理，握手签名的 request ID 是建连请求标识。签名取自 NewAPI 已认证的 UserId、TokenId 等上下文。发送方配置见 `pkg/kkaiattribution/config.go`，接收方配置为 `gateway.newapi_attribution.origins/secret`。这些结论描述两个固定版本源码可达的路径，实际渠道签名配置与字段覆盖需用集成用例验证。

Sub2 的 `middleware.NewAPIAttribution` 对覆盖的 POST/GET Responses 入口去除内部 header，使用配置的目标 origin 验签和 Redis nonce 防重放，成功后将 `NewAPIUserID/NewAPITokenID/NewAPIOrigin/NewAPIRequestID` 写进 context。验签已配置且有签名字段时，验签失败沿用 400 `INVALID_NEWAPI_ATTRIBUTION`。没有 verifier 或完全没有相关签名头时，请求继续至鉴权和下表的归属判断。已验的 origin 指此接收地址，同一地址可能接入多套 NewAPI。token ID 可用于关联诊断，变更终端 token 不应失去该终端用户已有的合法父响应。[现有验签中间件](../../backend/internal/server/middleware/newapi_attribution.go) · [现有 HTTP 归属](../../backend/internal/service/openai_gateway_response_handling.go)

为已有 `gateway.newapi_attribution` 增加仅服务端可配置的 `shared_relays` 列表，元素由稳定的 `namespace`、可用目标 `origin`、共享渠道专用的 Sub2 用户 ID 和专用 `api_key_ids` 组成。举例，namespace `newapi-main` 绑定该安装独占的渠道密钥记录 ID，轮换期间把新旧 ID 放在同一项。引用数据库 ID，不传密钥值。启动时校验正数、唯一 ID、非空稳定命名空间和 origin 与验签配置一致，禁止同一渠道专属 Sub2 用户跨 namespace 复用。一个接入方使用独占 Sub2 密钥。两套安装无法用同一把 Sub2 密钥和同一套验签设置区分来源。该映射识别渠道的可信身份边界，系统功能开关仍是全局唯一策略入口。部署有多个身份签发方且签发方相互不信任时，须按独立接收入口及独立 verifier 密钥隔离签发权，映射本身不提供密码学签发方证明。登记渠道须在新 key 接流前完成，并在所有接收实例上校验配置一致。用渠道专属的 Sub2 用户识别待登记或轮换的新 key：即使缺签名仍按共享匿名处理。未明确来源且未能从服务端接入配置证明是直连的请求，使用本功能时也只能使用独立输入或当前连接内已验证的状态。直连归类依据受控的 key 发放来源或直连专用组。在混用既有组无法区分时，先补清渠道归属。此配置面向 NewAPI 渠道，无需给每个上游 OAuth 账号登记。

| 下游身份 | 作用域和访问规则 |
|---|---|
| 已配置共享渠道，归属验签通过且匹配该 key 的允许 origin | 归属键以 `groupID + relay namespace + 已验 NewAPIUserID` 计算。每次先验证当前 Sub2 key、组及账号调度权限。来源或用户不同、已变更组、请求夹带其他人的父 ID，一律在上游发送前拒绝。 |
| 已配置共享渠道，签名缺失或 verifier 未配置 | 仅接受可独立执行、无跨请求引用的完整输入。每个 HTTP POST 使用临时作用域，不借用此前连接状态、turn state、内容推导的 sticky 或输出项。不发布可跨请求读取的父锚点。同一已认证 WS 内可沿其已确认且本连接生成的父响应继续，握手断开即失效。 |
| 已验证 relay claims 却没有匹配到可信映射，或 origin 与已配置项冲突 | 身份配置不一致。不得降级为直连用户处理跨请求引用。完整独立请求可按共享匿名模式处理，配置冲突产生脱敏原因。 |
| 服务端已确认的直连 Sub2 用户 | 使用 `groupID + Sub2 userID` 验父响应。兼容同组同用户多 key，基线历史 owner 缺 userID 的记录仅按原合同与原 key 精确匹配。新协议记录优先检查其类型，不能经旧 owner、响应账号或连接提示恢复其他来源的记录。 |

NewAPI 在已签名请求上可附 `X-Session-Id`，该值来自客户端会话提示，未纳入用户身份 MAC。Sub2 的 `explicitOpenAIHeaderSessionNames` 已通过 `openCodeSessionIDHeader` 接受该拼写，现有 `explicitOpenAIRequestSessionID` 还可能退到 `prompt_cache_key`。新路径在已验归属之后单独解析明确的线程/会话线索，复用 `resolveOpenAIWSClientThreadID` 和现有请求类型分道逻辑。处理 header 中的 thread ID、turn metadata、window ID，或 `client_metadata` 中的线程信息。对已验证并匹配的 NewAPI 来源复用现有显式头提取处理其 `X-Session-Id` 作为会话提示。在没有线程/会话提示时，已授权的显式父 ID 自身可用于续接。其余输入独立处理。缓存键、内容相似、request ID 和 thread ID 均不能证明终端归属。[现有执行作用域](../../backend/internal/service/openai_ws_execution_scope.go) · [现有会话亲和](../../backend/internal/service/openai_gateway_scheduling.go)

NewAPI 的 `SetupApiRequestHeader` 默认负责基础内容协商。`relaykit/dto/openai_request.go` 有 `ClientMetadata` 原始 JSON 字段，`newapi.Adaptor.ConvertOpenAIResponsesRequest` 返回 DTO。若实际 HTTP/WS 回路丢失线程提示，先对该渠道使用受控的逐头透传规则传递 `thread-id`、`x-codex-turn-metadata`、`x-codex-window-id`（按客户端实际发送字段选择）。如入站 WS 将不同轮次的线程变化仅放在帧体，确认 `buildResponsesWSCreatePayload` 经过 DTO 后保留对应 `client_metadata`。需要补改时仅在此处补传相应字段。只传会话而未取得线程时，不凭相同会话强行裁剪不同分支。必要时完整发送。vm2api `src/lib/protocol/handle-codex.mjs` 区分调度会话及父会话，相关实现可供字段分层参考。授权仍以 Sub2 接入规则判断。

### 状态存储和有效期

在 `OpenAIWSStateStore` 旁实现按已确认响应读取和条件发布的存储接口。Redis 保存跨请求授权所需的最小元数据。现有 group-scoped response→account、严格 egress binding 查询和本地连接池继续作为路由支持。[响应路由](../../backend/internal/service/openai_response_routing.go) · [状态存储](../../backend/internal/service/openai_ws_state_store.go)

| 状态 | 写入、存储和失效 |
|---|---|
| 已确认响应记录 | 以 `(groupID, digest(responseID))` 唯一定位。单条版本化 Redis 记录保存 owner 类型和摘要、parent ID 摘要、实际响应 ID 对应的账号/稳定凭据归属标识、出口绑定、传输、终态、模型及影响增量的设置摘要、有序输入/输出前缀的条数与摘要、关联工具及必要 item ID 摘要。对工具/项清单设条数与字节上限，超限标为“无法验证重建”，仍可向客户端交付这次结果。对输入、上轮实际输出与下一次输入使用同一规范化函数，按官方条目等价规则仅忽略指定内部 metadata。使用长度前缀并按规范化 JSON 计算摘要，保留数组次序、字段缺失与空值差异。计时起点取确认回合的时刻，按现有 response sticky TTL 到期（默认 3600 秒）。读取或迟到的重试不延长。 |
| 正在处理的轮次与稳定父点 | `response.created` 只建本轮待定状态。仅可用的成功完成记录升级为可恢复父点。failed、incomplete、取消未见终态、仅收到前导事件均不升级。每个子响应单独记录 parent。以本次观察的旧 head/version 作 CAS 推进同一 owner 与线程/lane 的便捷 head。冲突保留两份子节点，标记 head 有分歧或禁用隐式增量，等客户端明确父点或提交可验证的完整历史。不能按完成先后排序推断客户端分支。 |
| 会话级 HTTP 回退 | 以已授权主体和逻辑会话为键，在本地选择 HTTP 前把单向回退标记写入 Redis。显式父记录能关联该会话。会话活跃期间续期（沿用 session sticky TTL），分支共享传输偏好但保有独立父状态。已开始的回合按已冻结的策略收尾，未来回合和其他实例读取标记。确认为新会话或会话已过期且无有效父记录时才能再尝试 WS。Redis 不可用导致无法确认或发布回退标记时，该会话不再派发本轮，返回状态不可用。无可信会话的独立 POST 只在本请求回退。仅连接内有身份的 WS 可用连接本地标记直到关闭。 |
| 连接目录与重放材料 | conn ID、WS 对象、未确认前导事件、turn state、原始历史和工具参数只留进程有界内存。按 owner、账号凭据归属、实际出口、线程/lane 和有效期隔离，用既有池的 binding ID fence 校验。turn state 还绑定到同一用户回合。无法确认两个 POST 同属一个回合时重新取值，同一线程的下一独立回合不能继承此前的 turn state。新实例可读取 Redis 的授权与路由。只有上游可在该路由继续解析该锚点，或当前输入足以重建时才能继续。共享数据仅有摘要时不能反推出历史。会话提示遵循 session sticky TTL（默认 3600 秒），局部重放材料超过字节预算或关闭连接即释放。 |
| Redis 一致性和恢复 | 条件写入不可变响应记录（相同回执幂等，既有不同 owner/parent/route 不覆盖）。head 仅在记录已可读后按版本条件更新。即便只写入响应记录，显式父引用仍正确。使用现有有界独立上下文收尾。写失败不签发仅凭本机内存可对其他请求放权的记录。授权读取按错误、缺失、冲突分别处理：存储故障由 HTTP 503 `session_state_unavailable` 或相应可重试 WS 错误终止。已认证调用者无法看到父响应时返回基线不可见错误，避免泄露存在性。已证归属但状态失效且不能重建时沿用 409 `conversation_session_expired` 或 WS 等效错误。明确无依赖的独立请求仍可执行。 |

继续使用原有账号/出口实时准入。授权命中不保证该上游资源仍可用。按稳定账号主体和有效出口判定是否作废连接/增量，普通同主体 token 续期与主体变更分别处理。跨组、跨主体、旧出口到新出口均禁止借用旧连接、turn state 或隐式父点。若换路前已证旧父属于当前调用者且有可完整重建的历史，可在合规新路由开启独立完整回合。仅凭旧 response→account 或旧 sessionHash 不能给共用渠道授权。对无法识别新归属记录的旧实例，避免发布能被旧逻辑解释为“渠道 key 的 Sub2 用户拥有”的宽泛 owner。混部期间新锚点须路由给能校验它的实例，或在发送模型帧前拒绝。

### 分支、工具与开发验收

1. **显式父优先。** 带 `previous_response_id` 的请求在选号、抢连接、检查可重建性之前先验 owner。合法 A 可只带新增输入。显式声明的未授权父引用始终拒绝，即使用户同时提交完整历史。已经授权但确切缺少可用连接/锚点时，只在输入能与该分支的已确认历史对照、工具引用均可解析的情况下重建。普通新增用户文本没有历史证明。
2. **隐式增量。** 在可追溯的同一授权分支上比较稳定选项与有序前缀（含上轮实际产生的输出），完全匹配才截取新增项，保留上轮 ID。显式父和隐式 head 不一致时跟随显式父。无对应前缀、指令改变或分支不明时，仅当整个输入本身可执行才发送完整请求。状态未知时不得按会话文本相似裁剪。
3. **工具依赖。** 复用 `AnalyzeToolCallOutputContextCoverageBytes` 和现有类型判断核对 call_id，补齐凭据归属后的实际 item 解引用。基线覆盖函数把 `item_reference.id` 列为上下文 ID，单凭 ID 字符串匹配不能证明新账号/新连接能读取对应项。完整重建要求每个结果有同分支显式调用及必要上下文，或已授权、可解析的原始项。父 A 发出 c1/c2，单个回合依次交付 c2/c1 的结果仍分别对应原调用。两个 POST 都指向 A 是两个分支。第二个 POST 明确指向 B 才使用 B 的状态。已交付的本地工具事件不再次交付，可能已执行的服务端工具不自动重发。[工具覆盖判断](../../backend/internal/service/openai_tool_continuation.go)
4. **两端真实入口测试。** NewAPI 扩展 `relay/channel/internal_attribution_test.go`、`relay/channel/api_request_test.go`、`relay/responses_websocket_test.go`，用本地适配器分别发 POST 和 WS Upgrade，记录模拟 Sub2 实收的已验 user ID、接收 origin、线程来源及帧内元数据。Sub2 扩展 `newapi_attribution_test.go`、`openai_ws_execution_scope_test.go`、`openai_ws_state_store_test.go`、`openai_tool_continuation_test.go` 和公开 handler 的集成用例。覆盖同组多 key、独立/共享渠道、签名缺失与错误、一把渠道密钥下两个不同用户给出相同 thread/父 ID、一用户双窗口、单 WS 内与重连后的未签名引用、两个进程共 Redis、TTL/Redis 读写超时、A→B/C 并发与回执倒序、账号出口变化、重放预算溢出。对未授权/状态不明断言上游创建帧数为零。对正常续接核实 parent ID、增量数组、回合归属和工具顺序。用两个独立的 Redis client 与本地状态实例验证跨实例行为，避免相同对象的内存命中遮住持久化错误。

**较新发布线对照。** 本地 `release/v0.2.27-kkai@da2c61c02` 在 `newapi_attribution.go` 新增签名图片路由判断。Responses 签名主体与上下文键和本文基线相同。该提交的 `openai_ws_http_bridge_history.go` 引入 `ResponsesWSBridgeHistory.TryReserve/Release`、进程共享内存限额、字节测量与拷贝，在 HTTP bridge/WS ingress 中将不可保留的历史标为 lost 并用 WS 1013 提示重连和完整输入。实现新功能时复用这些预算和失败回执。分支所有权、共享用户归属和 Redis 响应节点仍需在目标提交验证。对 .27 的 string input 规范化、工具归属校验和出口选择以目标版真实 handler/forwarder 测试，保留现行兼容规则。

## Codex 上游传输、续接与交付

Sub2 基线 `e5517b6cb` 的真实 POST 经 `Responses` 标记 HTTP，`resolveOpenAIWSDecisionByClientTransport` 收到 HTTP 标记后选择 `client_protocol_http`。原生 `ResponsesWebSocket` 经 Upgrade 和逐轮钩子进入 `ProxyResponsesWebSocketFromClient`，已有 ctx_pool、passthrough、HTTP bridge 及插件分支。HTTP 前置还会拒绝部分 OAuth 账号使用显式父响应。只在手工构造 Gin Context 的 `forwardOpenAIWSV2` 单测上得到 WS 成功，不能证明真实 HTTP 入口会走这条路。[HTTP 与 WS 入口](../../backend/internal/handler/openai_gateway_handler.go) · [入站协议对上游决策的约束](../../backend/internal/service/openai_client_transport.go) · [原生 WS 路由](../../backend/internal/service/openai_ws_forwarder_ingress.go) · [现有转发单测](../../backend/internal/service/openai_ws_forwarder_v2_test.go)

复用 `forwardOpenAIWSV2` 的建连、账号出口和 `response.create` 编码。从其 Gin 写出逻辑与 native WS 路径中提取一次物理尝试所需的读帧、终态和发送结果，两入口各自交付。原生 WS 一次连接可收到多次 create，按轮取策略和预算。新策略的选定入口一律进入该发送层。盘点原生 ctx_pool、passthrough 首帧和后续帧的直接写入，防止有任一业务 create 绕过准入、发送状态与 `takeOpenAIModelDispatch`。每轮新建独立的请求与派发预算，内部预热与 ping 不消耗模型派发计数。分别注入第一轮、第二轮写后断线，断言各轮至多一次模型执行。[原生发送](../../backend/internal/service/openai_ws_forwarder_ingress.go#L1052) · [passthrough 首帧](../../backend/internal/service/openai_ws_v2_passthrough_adapter.go#L1169) · [后续帧](../../backend/internal/service/openai_ws_v2/passthrough_relay.go#L216)

HTTP 入口直接调用同一实际发送层，避免重新走整套 handler、重复选账号或重复结算。每次物理尝试均携带同一个逻辑轮标识。入口传输与实际出站分别记录。[现有 WSv2 发送点](../../backend/internal/service/openai_ws_forwarder_v2.go) · [WS 逐轮入口](../../backend/internal/service/openai_ws_forwarder_ingress.go) · [尝试预算](../../backend/internal/service/openai_retry_budget.go)

### 官方协议的四个生命周期

| 生命周期 | 官方行为与 Sub2 的实现约束 |
|---|---|
| 逻辑会话 | 官方先查 provider 的 WS 能力及本会话的禁用标记。握手明确收到 `426 Upgrade Required` 会触发 `try_switch_fallback_transport`，清空旧 WS 状态并在此会话后续沿用 HTTP。可恢复鉴权错误另走 auth recovery，普通错误沿原类型返回。预热中 `requires_http_fallback()` 的消息过大错误也可触发切换。Sub2 将会话回退标记绑定可信主体和会话。没有可验证会话时只作用于本请求。 |
| 用户回合 | 官方 turn state 可贯穿一个用户回合中的多次模型采样及工具续接，跨独立回合时重新取值。HTTP POST 之间关联回合须有可信归属和关联依据。账号鉴权归属、出口或连接兼容性变化时，丢弃失效的复用状态。 |
| 物理连接 | 预连接 `preconnect_websocket` 只建连，不发送 prompt。`prewarm_websocket` 在 WS 可用且尚无已准备的可用连接时，发送 `generate=false` 并等待 `Completed`。内部预热不计业务派发，不公布预热 ID、不生成用户账单。预热占用连接与控制尝试预算。显式下游 `generate=false` 按原生请求对调用者返回确认，避免叠加内部预热。 |
| 单次推理 | 可复用已确认的预热响应且输入满足增量条件时，首个真实 `response.create` 引用预热 ID 并发送真实后缀，完全相同可发 `[]`。官方 `reuse_response=false` 在等待预热结束前清除待续接状态，仍复用可用连接，真实推理提交可独立执行的输入。不可把预热收到的任意首帧、EOF 或仅有连接租约已暖标志当作成功响应锚点。 |

固定版本定位见 [WS 能力](https://github.com/openai/codex/blob/582e5f8ff3e086b733c1cc86db690fb0cd30bae9/codex-rs/core/src/client.rs#L1436)、[turn state](https://github.com/openai/codex/blob/582e5f8ff3e086b733c1cc86db690fb0cd30bae9/codex-rs/core/src/client.rs#L381)、[连接预建](https://github.com/openai/codex/blob/582e5f8ff3e086b733c1cc86db690fb0cd30bae9/codex-rs/core/src/client.rs#L1905)、[握手分类](https://github.com/openai/codex/blob/582e5f8ff3e086b733c1cc86db690fb0cd30bae9/codex-rs/core/src/client.rs#L2485)、[预热及复用控制](https://github.com/openai/codex/blob/582e5f8ff3e086b733c1cc86db690fb0cd30bae9/codex-rs/core/src/client.rs#L2796)、[会话回退](https://github.com/openai/codex/blob/582e5f8ff3e086b733c1cc86db690fb0cd30bae9/codex-rs/core/src/client.rs#L2959) 与[错误类型](https://github.com/openai/codex/blob/582e5f8ff3e086b733c1cc86db690fb0cd30bae9/codex-rs/protocol/src/error.rs#L563)。Sub2 现有 `performOpenAIWSGeneratePrewarm` 当前由默认 false 的 `gateway.openai_ws.prewarm_generate_enabled` 控制。原模式仍读该值。新策略在新鲜、可独立执行、尚无可复用上游状态的合格首轮自动按上述条件预热。带已授权显式父、必须续接的工具、显式 generate=false 或已准备就绪时跳过内部预热。恢复历史而不采用其预热响应时按 reuse_response=false 处理。复用现有预热帧的生成和消费，让调用者区分“已暖连接”和“有可授权引用的已确认锚点”。[现有预热](../../backend/internal/service/openai_ws_forwarder_support.go)

**显式客户端预热有自己的响应。** NewAPI 的 `relay/responses_websocket.go:buildResponsesWSCreatePayload` 携带入站的 `generate` 字段。在真实 WS 入口连发两帧：第一帧 `generate=false`，上游只预热，客户端收到包含其已授权父 ID 的 Completed。第二帧带这个 ID 和 `input=[]`，上游在可用上下文中完成一次真实推理。断言物理预热一次、模型执行一次、业务结算一次。预热帧的传输不兼容或连接已损坏时返回相应错误，严禁删除 `generate=false` 交给普通 HTTP 当作模型推理。内部预热 ID 只留给同一受权执行上下文。

NewAPI 同一文件的创建分支调用 `PrepareRequestBilling`，多个终态和收尾分支调用 `ConsumeResponsesQuota`。双帧测试须分别核对 NewAPI 对终端的余额/预留和 Sub2 对渠道的账目，覆盖按次固定价、缺 usage 时的估算、正常结束与断线释放。若 NewAPI 对显式预热产生计费，则在受信 Sub2 渠道为经双方确认的预热分离业务结算，按原方式执行权限与限流检查，幂等释放预留。客户端自报 generate=false 本身不能证明某次模型执行应免计费。

### 已完成父响应与输入增量

官方 `prepare_websocket_request` 先取已完成的 `LastResponse`、非空父 ID 和上一轮请求。`get_incremental_items` 对比模型、tools、tool_choice、parallel_tool_calls、reasoning、store、stream、include、service_tier、缓存设置及 text 等影响上下文的请求属性。`stream_options`、部分逐请求元数据和逐请求授权字段不参与此等价比较，当前请求仍逐次鉴权。再按原顺序比较“上次规范化请求的输入项 + 上次由服务端加入的输出项”与本次输入的前缀，仅略过官方明确允许忽略的内部元数据。相等后才发送父 ID 加精确后缀。保留 Sub2 接受的开发者指令等字段的语义，指令变化时禁止使用旧锚点裁剪。历史缩短、分叉或设置变化时，有可独立执行历史则发全量。仅会话或缓存标识相同、提示词相似或连接可用均不能证明前缀成立。[属性逐项对比](https://github.com/openai/codex/blob/582e5f8ff3e086b733c1cc86db690fb0cd30bae9/codex-rs/core/src/client.rs#L495) · [父响应及前缀](https://github.com/openai/codex/blob/582e5f8ff3e086b733c1cc86db690fb0cd30bae9/codex-rs/core/src/client.rs#L1842) · [实际提交](https://github.com/openai/codex/blob/582e5f8ff3e086b733c1cc86db690fb0cd30bae9/codex-rs/core/src/client.rs#L2581)

客户端显式提交 `previous_response_id=A` 加增量时，先验证父响应可见性，再解析分支状态、实际账号、出口和可用连接。授权父在原上下文上可用时直接续接。失效时仅允许提交可证明完整、包含依赖项的历史。否则返回可识别的续接错误。例如 A 知道“订单号 42”，下轮只问“它是多少”，删除 A 重新发送会改变问题。当前 `Forward` 对没有 function output 的无效父 ID 存在删字段重试，另有处理加密内容的重试分支，均须在新增路径按完整历史证明约束。恢复工具回合须解析每个 `call_id` 和 `item_reference`，允许一次 create 逆序上传两个合法结果。来源不明的父 ID 即使附带整段历史也先按不可访问处理。[当前重试](../../backend/internal/service/openai_gateway_forward.go) · [工具依赖](../../backend/internal/service/openai_tool_continuation.go) · [响应归属和路由](../../backend/internal/service/openai_response_routing.go)

固定官方实现从归一化的 `OutputItemDone` 收集输出项，在 `Completed` 时发布 `LastResponse`。两入口均以完成项计算历史前缀。早期 delta 与最终 done 有差异时以完成项为准，测试要同时检查客户端交付与下一帧输入。[官方归集及发布](https://github.com/openai/codex/blob/582e5f8ff3e086b733c1cc86db690fb0cd30bae9/codex-rs/core/src/client.rs#L3190)

同一 A 并发派生 B、C 时，各自持有 A 的已完成不可变快照，B、C 的新 ID 分别绑定各自分支。相同物理连接若无法可靠区分并发 create，则以可取消队列串行独占或使用独立且可安全续接的连接。后到的完成事件不能改写另一分支选用的父。若某种上游连接只对最近一次响应提供续接（如 store=false 的连接内状态），先完成 B 可能使 A 在这条连接上失效。只有能确认仍可引用 A 才发 C 的增量，否则用已授权的完整历史重建 C 或在发送前返回续接错误。不能靠同连接排队假定 A 可继续读取。上游响应 ID 到账号/出口/连接的现有映射仅回答路由问题，需在访问前和提交新 ID 时应用调用者归属。直连请求保留同组同已认证用户多 key 的原规则。受信 NewAPI 共用渠道经过签名验证后使用来源加终端用户。缺少可信终端归属的跨请求流量只接收独立完整输入，禁止根据共享 key、自报会话 ID、文本和缓存键继承其他请求状态。[现有 HTTP 归属](../../backend/internal/service/openai_gateway_response_handling.go) · [NewAPI 验签](../../backend/internal/server/middleware/newapi_attribution.go) · [连接作用域](../../backend/internal/service/openai_ws_execution_scope.go)

### 派发、回退与取消

为每次物理尝试明确记录业务创建的发送状态，同时记录下游是否开始语义输出。连接尝试、内部预热、真实业务派发分别计数。下列判断位于包住所有发送点的逻辑回合内。`forwardOpenAIWSV2` 的 `WriteJSON` 和 HTTP 请求体进入传输前设置发送状态。无法取得可靠的零业务字节证据时按“可能已执行”收尾。任何重试均复查下游仍在线、共享预算及剩余时间、凭据和父历史约束。[WS 写入与读循环](../../backend/internal/service/openai_ws_forwarder_v2.go) · [现有重试分类](../../backend/internal/service/openai_gateway_service.go) · [外层选路与重试](../../backend/internal/handler/openai_gateway_handler.go)

| 可观察事实 | 处理与测试断言 |
|---|---|
| 拨号或升级阶段，确定业务创建未发送 | 在预算内按分类重连。握手 `426` 可切换本会话 HTTP。在新传输上有可用且已授权父，或能构造独立完整输入时，才可发送本轮。仅增量且历史不可恢复时返回续接错误。模拟上游最多执行一次。 |
| 收到明确业务拒绝 | 鉴权、429、额度与已识别的业务拒绝走原有分类。只有明确拒绝执行且原策略允许的情况才考虑换路或更正字段。保留错误、冷却/刷新、副作用及预算。消息过大类要区分预热与业务帧，并证明上游未执行本轮。 |
| 开始写创建帧、短写、写超时、已写成功但首事件前断线，或上游已确认接受后中断 | 标明结果不确定或已接受后中断，结束本轮。各层都禁止自动重发，包括同号新连接、HTTP fallback、换号和 HTTP 底层的自动重试。没有下游正文也可能已有服务端工具执行。丢弃已污染/不确定的连接。 |
| 收到前导元数据、keepalive | 单独记录连接活跃或首字节。将尝试专属前导帧短暂有界暂存。保活不能证明业务未发送，前导帧不能作为完整回答或业务计费依据。 |
| 正文、拒绝内容、客户端可执行工具调用或其有效参数已准备交付 | 在第一次有意义交付前提交本次尝试，再按序交付前导及业务事件。此后中断按入站协议结束流并归集可证用量。无增量的有效终态也能提交。 |
| 客户端取消或 context 超时 | 队列、拨号、预热、退避等待和新发送及时退出。若业务已发，仅对该次尝试按现有资源上限、短超时做有限收尾，保存已知用量。`defer` 或幂等释放一次租约、出口和预算占用。 |

**NewAPI 的重试也要收住。** 新策略输出区分未派发的临时故障、已拒绝和可能已执行。对已写 WS create 或已提交 HTTP 请求体但响应中断的请求，返回机器可读的 `upstream_execution_uncertain`。HTTP 已出流按既有协议结束。未知状态禁止走“可重试的上游 5xx”默认分类。以 NewAPI 的 `controller/relay.go:decideRelayRetry` 和原生 WS 转发循环做实测。若现有适配器不能识别该错误，则仅对受信 Sub2 渠道的该错误映射 `ErrOptionWithSkipRetry`，并对已开始上游创建但未收到任何回执的渠道连接断开采用同样的保守判断。WS 错误帧要在关闭前尽力交付，以业务帧而非只靠 close code 判断。测试故意允许自动切第二渠道，断言两个渠道累计最多一次实际执行。外部终端以新请求重新提交（含 SDK 自行重试）具有独立生命周期。在缺乏端到端业务幂等键时不能承诺跨这些请求只执行一次。

`Forward`、`forwardOpenAIWSV2`、handler 的 failover 与 HTTP 客户端须传递同一份发送结果。当前 `read_event`、`write_request` 可被归为可重试，且部分路径仅凭未写客户端判断。新路径在 WS 内层已结束本轮时，禁止外层再次派发。旧路径开关关闭时仍有独立的原有重试语义。[WS 错误分类](../../backend/internal/service/openai_gateway_service.go) · [当前业务发送处](../../backend/internal/service/openai_ws_forwarder_v2.go) · [handler](../../backend/internal/handler/openai_gateway_handler.go)

### 三种交付格式

| 真实入口 | 适配要求 |
|---|---|
| HTTP SSE | 由同一上游帧解析器读取原始事件。输出与已校验 JSON `type` 相同的 `event: …`、原 JSON 的 `data: …` 和空行，保持顺序、合法事件名与编码。保留既有对用户可见字段的转换、隐私清理及模型名还原。当前 `forwardOpenAIWSV2` 输出 SSE 仅写 `data:`，需补齐。 |
| HTTP 非流式 JSON | 保存有界 accumulator。按 `output_index`、item ID、`content_index` 归并文本、reasoning/refusal 和工具参数，保留 `call_id`、顺序及终态字段。若 terminal `response.output` 不完整，从增量/已完成 item 重建，保留 status、failure/incomplete 原因、usage 和其他原字段，避免重复终态项。模型名和错误清理沿既有 HTTP 交付政策。|
| 原生 WS | 每个业务事件按现有 WS 协议转发。保留每轮 ID/原序、终态和既有握手后错误形式。三条路径均识别 `response.completed`、`response.failed`、`response.incomplete`。无终态 EOF 是中断。任何模式都不泄漏网关内部预热和临时父 ID。 |

`handleSSEToJSON`、`normalizeResponsesStreamingTerminalOutput`、`collectRawResponsesOutputItemsFromSSE`、`reconstructResponseOutputFromSSE` 提供已存在的重建依据，可抽出可逐事件复用的小段累积器，避免在内存中重新拼接整条 SSE。`forwardOpenAIWSV2` 的非流式分支现直接解包终态 response，终态缺 output 而前序含正文或工具时会漏交付。沿用服务端既有容量限制并定向覆盖它。[HTTP 累积与输出恢复](../../backend/internal/service/openai_gateway_response_handling.go) · [WS 转 HTTP 输出](../../backend/internal/service/openai_ws_forwarder_v2.go)

### v0.2.27 已有的转发语义

本章代码定位以 `e5517b6cb` 为准。另对照本地 `release/v0.2.27-kkai@da2c61c02` 的以下变化，按目标分支实现核验，无需复制两套状态机。

- Desktop 的受控上下文渲染、独立 browser tabs 和 automation heartbeat 已有规范化与严格诊断。保留 `normalizeCodexUntrustedContext` 在验证工具引用与历史裁剪前的接入时序，以及原有类型、可见文本、LaTeX 和合法声明工具行为。真实工具回传仍须关联其合法调用。相关提交 `44c2152d6`、`bc1a71708`、`9c47d2eca`，对照该 ref 的 `backend/internal/handler/openai_page_context.go`、`openai_desktop_context_http_test.go`。
- `0e35d49c9` 在 `backend/internal/service/openai_ws_string_input.go` 规范化 WS 的 string input。非空串转单条 user 消息并保留原始空白，纯空白转 `[]`。在两种入口供上游前缀比较前使用一致的规范形式。已规范化数组直接复用。
- `c5b12503b`、`293428484`、`9e63d8b98` 在现有反向桥（入站 WS 转上游 HTTP）的 `openai_ws_http_bridge_history.go` 中将历史限制为每连接 64 MiB、进程 512 MiB，按联合项计量，回合结束扩容失败丢弃已不可缓存的历史。新入口共享同一总量约束或接受相等强度的总量准入，避免不同适配器分别放大进程上限。丢失历史后，下一次仅增量请求按续接错误收尾。
- `cbde784ed` 的普通 HTTP 在特定首输出前 reset 可重试。合并时保留原场景，并使新策略与其切换后的 HTTP 遵守本次实际发送证据。`d6f167622` 的安全审核详情清理须覆盖 JSON、SSE、WS 和错误路径。保留 `56e27df2d` 的模型 ETag 元数据与 `e7f32da0a` 的 Retry-After 语义。

### 实现阶段的定向验收

通过真实 HTTP POST、GET Upgrade 和可控 fake upstream 记录握手、连接归属、预热帧、业务创建帧、上游实际执行次数、客户端交付和连接释放次数。用合成订单与并行工具样例，不用线上凭据。以下名称带 `CodexOAuth` 的测试待实现。先核实 `go test -list` 命中预期用例，避免空匹配误报通过。均在 `backend/` 运行。

| 推荐用例前缀/场景 | 必须断言 |
|---|---|
| `TestCodexOAuthIngress` | 开关、约束、真实 HTTP 与 WS 入口，POST JSON、SSE、原生 WS 三种交付均观测到正确出站。带归属父可继续，通过 shared NewAPI 的两名用户相同外观 ID 不会串线。 |
| `TestCodexOAuthTurn` | 首次适用预热、显式 `generate=false`、旧模式关闭预热与新模式按条件预热、允许与禁止使用预热锚点、预热失败、第二次连接复用、完整前缀、切换模型/工具/指令及已改变历史、A→B/C、断连仅 delta、两个工具逆序与串联新 ID。比较各物理帧的准确输入及父 ID。 |
| `TestCodexOAuthDispatch` | 未发送时 `426` 会话内回退、其他会话仍可 WS。模拟短写、写后断连、已执行 hosted tool 后未回首帧、仅保活、文本或工具开始后断流、取消、等待释放。分别断言业务执行次数、不同账号收到的创建数、外层 failover、无重发和资源释放。 |
| `TestCodexOAuthDelivery` | named SSE、JSON 输出不同 index 交错、terminal 空 output、completed/failed/incomplete、无终态 EOF、拒绝、工具参数与部分用量。每轮只有一笔应有的结算。 |

```sh
go test -tags=unit ./internal/handler -list 'TestCodexOAuthIngress'
go test -tags=unit ./internal/service -list 'TestCodexOAuth(Turn|Dispatch|Delivery)'
go test -tags=unit ./internal/handler -run '^TestCodexOAuthIngress' -count=1
go test -tags=unit ./internal/service -run '^TestCodexOAuth(Turn|Dispatch|Delivery)' -count=1
```

在含 `.27` 变化的目标分支上，保留原有用例并通过正常入口覆盖新开关的开与关。先列出测试文件实际使用的构建标签，再运行匹配到的定向测试。未执行测试时不把计划记作通过。

```sh
go test -tags=unit ./internal/handler -run '^Test(OpenAIResponses_Desktop(ContextInHistory|RawHeartbeatHistory)|NormalizeCodexDesktopContextRenderers)$' -count=1
go test -tags=unit ./internal/service -run '^Test(ResponsesWSBridgeHistoryConcurrentProcessBudget|OpenAIWSHTTPBridge(SharedItemsCountedOnceForLargeFrame|EndOfTurnResizeFailureDropsHistory)|OpenAIForward(DoesNotReplayHostedToolsOnReset|RetriesConnectionResetOnlyOnce))$' -count=1
```

## 用量、调度结果与观测

一个业务回合只有一个结算入口。HTTP 在 `Responses` 的 `submitResponsesUsage` 提交，原生 WS 在逐轮 `AfterTurn` 提交。物理尝试只返回本次的上游响应、终态和已确认用量。每轮结束冻结下游请求标识、原始负载哈希、入站 stream 标志、模型映射、定价时刻、账号、订阅和可核实用量，再交给既有异步任务。预热单独计数，不提交模型用量。明确未执行的尝试无模型账单。业务可能已执行但没有可核实用量时记“结果未知”，保留既有错误审计，不估算扣款。[HTTP 结算入口](../../backend/internal/handler/openai_gateway_handler.go#L902) · [逐轮结算](../../backend/internal/handler/openai_gateway_handler.go#L3403)

| 落点 | 具体改动和不变量 |
|---|---|
| `OpenAIForwardResult`、`RecordUsage`、`UsageLog.EffectiveRequestType` | 在结果中携带实际出站传输。新路径的 `OpenAIWSMode` 按原来的**入站 WS 结算与报表**语义填写。HTTP→WS 仍使用 `resolveUsageBillingRequestID` 的 HTTP 优先级，并从原 HTTP 请求判定 sync/stream。WS→WS、WS→HTTP 均沿用原生 WS 的逐轮 ID 语义，避免多个回合共用一个握手请求 ID。若有可核实的部分用量却无 response ID，使用首次业务发送前分配、各尝试共享的该回合唯一 ID。成功回调和重复提交使用同一份冻结结果。历史调用未携带新字段时维持旧解释。[结果和调度](../../backend/internal/service/openai_gateway_service.go#L241) · [账单 ID](../../backend/internal/service/openai_gateway_usage.go#L349) · [请求类型](../../backend/internal/service/usage_log.go#L81) |
| 上游标识、终态与健康统计 | `usageUpstreamRequestIDPtr` 按实际出站判断是否有本次 HTTP 响应头。WS 握手 ID 不能充当复用连接各轮的上游请求 ID。`SucceededForScheduling` 及调用它的成功记账分支须依据本轮终态。HTTP→WS 的 failed/incomplete 不能清除模型故障状态。保留 WS→HTTP 现有终态判定。业务拒绝、额度和鉴权沿各自错误分类处理。[上游请求 ID](../../backend/internal/service/upstream_request_id.go#L43) · [终态判定](../../backend/internal/service/openai_gateway_service.go#L319) |
| 部分用量和取消 | 基线 WS 的 `AfterTurn` 在 `turnErr != nil` 且无图片时会提前返回。新路径在非空部分结果含可核实用量时亦走同一个入账入口。已有专门错误用量记录（如已处理的风控结果）保留互斥。最后一次读取、取消和重复回调竞争时只提交冻结的终态或部分结果一次。异步写入沿用原请求上下文复制。对新路径需记账的文本回合覆盖 worker pool 饱和，复用现有 mandatory 提交通路的有界回退，保留余额预留的释放语义。[异步上下文](../../backend/internal/handler/openai_gateway_handler.go#L252) · [用量任务](../../backend/internal/handler/openai_gateway_handler.go#L3793) |
| 数据库去重 | 保留 `(request_id, api_key_id)` 唯一键和金额/用量指纹。不能先对同一个逻辑 ID 写半笔账，再以另一份 token 数、更换的账号或按物理尝试改写后的负载生成第二份指纹。保留正常模式和 simple mode 既有计费政策。验证重复回调后实际余额/订阅和用量日志，而非只统计某函数调用次数。[指纹](../../backend/internal/service/usage_billing.go#L110) · [数据库去重](../../backend/internal/repository/usage_billing_repo.go#L69) |
| 限额头的时间 | 现有 `ParseCodexRateLimitHeaders` 会写入解析时的当前时间，HTTP、WS handler 也会从结果头更新账号快照。新路径仅在实际收到新握手头、HTTP 响应头或新配额事件时提交样本，取首次观测时刻。禁止从池连接每轮重复提交旧握手头。并发异步写入按账号、同一配额来源比较样本时间，只接受更新的样本，维持影子账号现有配额归属。429 的冷却保持原处理。[限额解析与写入](../../backend/internal/service/openai_gateway_usage.go#L1002) |

使用现有结构化日志分别记录入站协议和流式模式、实际出站协议、开关快照、所选路径和原因、拨号/预热/创建次数、连接复用、是否可能已发送、首次有效输出/终态、结算是否为部分用量。保留现有时延口径，另记本策略的拨号与首个有效事件耗时。观测按入口分组，分母取命中新策略的逻辑回合，分别统计尝试 WS、成功 WS、回退 HTTP 与状态不确定。用限定值作为指标标签，实例和请求用既有脱敏关联，不采集正文、授权头、工具参数或可重放的父状态。

## 实施次序和验收记录

1. **先锁定入口行为。** 在可控上游捕获握手、预热与每次真实创建。用固定的官方版本和合成输入生成对照样例，列出稳定字段、允许忽略的动态值、连接次数、业务执行次数和终态。按实际 NewAPI 渠道适配器分别走 HTTP POST（JSON、SSE）和 WS GET Upgrade。使用两个用户、一个共享渠道、两个并发分支，先检验身份和输入到达 Sub2 的形态。下列用例覆盖不了的实际入站形态要在实现前落实对应适配器。
2. **先完成策略读取和授权，再接真实发送点。** 先编写默认开启/强制 HTTP、父响应授权、已发不得重发和记账兼容用例。提交旧路径的公共提取时，保持其独立回归通过。将新模式的规范化、输出适配和逐轮状态一起接入 POST 与原生 WS。两种入口共享经验证的发送状态和结果类型。整套策略随实现一同交付默认开启。
3. **在本地做新旧兼容演练。** 用旧实例和候选实例共享一套测试 Redis/设置库，让父、子回合分别命中两实例，再反向和关闭开关重测。断言未知新状态的旧实例实际发出模型请求数为零。若当前旧版本接受未经验证的父响应并继续发送，应先交付能验证/拒绝新状态的兼容读取改动，再交付默认开启的功能版本。旧回滚实例也要具有这项能力。开关关闭供日常撤回，版本回滚须实测旧读取端处理新响应的行为。发布沿现行蓝绿手册。
4. **核对资源占用。** 在同一台测试机以相同输入和并发执行对照组与新模式，分开记录独立首轮、同线程续轮、并发分支和大工具结果。核对设置数据库每轮查询数、Redis 读写、WS 池与出口租约回收、首个有效事件延迟、内存及取消后的持续占用。达到项目现有容量或请求预算时须返回明确错误，记录输入大小、并发和结果。验收材料附具体数据及偏差，不能从方案预判性能。

**重复执行的最小验收集。** 使用真实 handler、可观察收到创建帧的测试上游、既有鉴权/扣费入口和可控故障。每行保存预期与实测的差异。下面是开发阶段必须覆盖的断言。

| 场景 | 服务端和客户端同时核对的结果 |
|---|---|
| 首轮、适用预热、同连接后续、独立新会话、已授权同一父并发 B/C | 业务每轮创建一次。核对官方固定版的帧顺序、父 ID、增量输入。B/C 使用各自分支，无串话和重复预热。 |
| HTTP 同步、HTTP SSE、原生 WS，覆盖标准入口及别名 | 记录实际 WS/HTTP 出站。分别比对 JSON 的完整 output、具名事件/顺序/终态、WS 返回帧。覆盖正文、reasoning、拒绝、并行工具、缺终态、failed、incomplete。附一个历史改变、需发完整输入的样例。 |
| 拨号未成功、预热失败、握手业务拒绝、帧写入不确定、上游收到 create 后立即断线、仅下游心跳、已交付工具、取消 | 可回退的请求最多产生一次实际模型执行，回退后同一会话后续两轮不重复探测 WS。对可能执行的请求按状态机结束。NewAPI 的 HTTP 和 WS 入口均不自动再派发执行状态不确定的回合。所有重试受同一物理预算约束。 |
| 正常与部分用量、重复回调、并发限额刷新 | 余额与订阅两种模式各测一次，另测 simple mode。两次回调的请求 ID/指纹一致，实际扣费和用量记录各一笔。一把渠道 key 下两个不同用户同时发起独立 HTTP 请求，沿现有请求 ID 中间件各自结算一笔。原生 WS 两轮分别计费，HTTP→WS 的历史报表仍为 sync 或 stream。旧握手样本不会覆盖另一个实例取得的新样本。 |
| 系统开关、设置/Redis 故障、代码回滚、共享 key 和无可信身份 | 执行各章的多实例与归属用例，包括渠道轮换新 key 未登记、关闭后另一终端使用此前父 ID、旧实例只认识渠道级 owner 三种情况。附双方身份和请求的脱敏编号、物理执行数及实际响应，校验独立完整输入可用、未授权引用零派发。回滚时复测执行数、下游可见错误和重复扣费。 |

可直接扩展现有 [终态兼容用例](../../backend/internal/service/openai_response_terminal_usage_compat_test.go)、[WS 服务层测试](../../backend/internal/service/openai_ws_forwarder_v2_test.go)、[HTTP 异步用量上下文测试](../../backend/internal/handler/openai_gateway_usage_context_test.go)、[账单标识回归](../../backend/internal/service/openai_gateway_record_usage_test.go#L1026) 和 [余额/订阅数据库去重测试](../../backend/internal/repository/usage_billing_repo_integration_test.go)。实现阶段从 `backend/` 运行与实际改动配套的定向测试。比如可先运行以下已存在的用例，再为新增的故障注入/多实例用例补充具体名称和结果。第二条使用项目的 integration 测试数据库环境。

```sh
go test -tags=unit ./internal/service -run '^(TestOpenAIGatewayServiceRecordUsage_WSModePrefersUpstreamRequestIDOverClientRequestID|TestOpenAIGatewayServiceRecordUsage_DuplicateBillingKeySkipsBillingWithRepo|TestParseSSEUsageEffectiveTerminalRules)$'
go test -tags=integration ./internal/repository -run '^TestUsageBillingRepositoryApply_(DeduplicatesBalanceBilling|DeduplicatesSubscriptionBilling|RequestFingerprintConflict)$'
```

## 交叉评审记录

网关接入、会话归属、协议转发三个角色分别执笔并交换源码审查，主审补齐用量和整链路验收。修订后纳入以下开发判据。

| 审查交点 | 采纳的修订 |
|---|---|
| 设置与身份归属 | 设置读取异常或管理员关闭功能后，对新父响应仍须先验归属。共享渠道换 key 的过渡期不能把终端识别为直连用户。 |
| 会话与协议 | 区分会话级 HTTP 回退、回合级 turn state、连接级预热和分支父响应。B、C 同指向 A 时逐个证明 A 在所选上下文中可续接。 |
| 协议与计量 | HTTP 和 WS 的全部业务创建点受同一回合派发规则约束。区分客户端显式预热与网关内部预热，验证输出项在 done 时修正，以及已发送但无回执时的 NewAPI 重试行为。 |

本稿完成了源码对照与文档审查。实际帧序、可续接范围、NewAPI 渠道行为、多实例资源开销和结算结果由上述实现阶段用例给出实测记录。
