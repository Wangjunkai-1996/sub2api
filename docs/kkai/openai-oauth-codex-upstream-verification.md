# Sub2API 的 OpenAI OAuth 上游转发验收

核验日期为 2026-12-05。Sub2 开发基线为 `release/v0.2.27-kkai@da2c61c02`，NewAPI 基线为 `production/kkrich@5cdd458b9`。测试使用本地工作树和回环模型上游。下文的 Sub2 Go 命令从 `backend` 执行，NewAPI Go 命令从 NewAPI 根目录执行。双仓回环脚本从 Sub2 根目录执行。

## 接入条件

共享渠道管理员在所有接收实例的 `gateway.newapi_attribution` 配置签名接收 origin、verifier 密钥、`shared_relays` 的稳定 namespace、专用 Sub2 用户 ID 和新旧渠道 key 的数据库 ID。直连专用组登记在 `direct_group_ids`。已验签的用户 ID 与登记来源必须对应。签名缺失、来源冲突、专用用户使用未登记的轮换 key 时，HTTP 只可独立输入，原生 WS 可使用当前已认证连接中确认的状态。样例见[部署配置](../../deploy/config.example.yaml)。

旧实例使用[兼容补丁](openai-oauth-codex-legacy-da2c61c02.patch)。补丁适用于上述基线，旧 WebSocket 的首帧和后续帧会校验父 ID。未登记的旧原生会话在重连时可能要求客户端重发完整历史。同一连接中已确认的父点、已登记的 HTTP owner 继续按代码校验。新节点发布的 Redis 回执和路由提示均通过新归属逻辑读取。未安装补丁的旧 WS 实现会尝试去除无法定位的父 ID。混合版本接入需先升级旧节点的兼容拒绝逻辑，或由路由器将 Responses WS 全量送到支持新协议的节点。

## 已执行的定向验证

| 检查 | 可观察结果 |
|---|---|
| 共享渠道与直接调用者 | 同渠道同用户轮换 key 可以读父状态。同一 key 下另一个用户、缺签名或未登记的轮换 key 均被拒绝。已确认直连组中的同一 Sub2 用户使用另一把 key 可读取已确认的父点。 |
| 续接与物理连接 | 第一次完成 A 后，在同一有效连接依次提交 c2、c1 的结果。B 完成后，再次引用 A 的纯增量被拒；带可核对的历史在另一连接完整重建 C。独立请求中伪造的 item reference 无法证明可重建。完整前缀支持空增量；指令变化或完成项不全时发送完整输入。 |
| 匿名 WS、关闭开关与错误 | 已认证匿名 WS 可用其私有父点，重连无法访问。匿名回退保持在同一 WS。开关关闭对已签发新父返回 409，设置读取失败或归属存储读取失败返回 503。新父不能通过原始 response ID 在老版账号表或老 HTTP owner 表中获得权限。 |
| Redis 竞争、TTL、回退 | 两个独立 Redis client 从同一父 A 同时提交 B、C，两个回执都可读，head 标记分歧。重复确认不延长回执 TTL，冲突写入被拒。跨实例看见会话级 HTTP 回退，其他会话独立，超时标记消失。后端为 miniredis。 |
| 入站和旧版混部 | 公开 HTTP POST 的 SSE、JSON 和原生 WS 连接覆盖业务创建与隐藏预热，旧模式及切换开关重连也已通过。旧版兼容测试使用本地真实 WebSocket Upgrade，验证跨请求未授权父在首帧被拒，账号调度前的用户并发获取次数为零。先完成一轮、随后传入另一父 ID 时，模拟上游累计只有一次业务创建。 |
| 签名与配置 | 验签中间件覆盖 WebSocket 握手、篡改、不同已验用户、重放、无签名和错误配置。配置用例读取带 namespace、两个 key ID 和直连组的 YAML，并拒绝重复用户、重复 key、不可信 origin 及无效组。 |

```sh
GIN_MODE=release go test -tags=unit -timeout=90s ./internal/config ./internal/repository ./internal/service -run '^Test(NewAPISharedRelayOwnerConfiguration|CodexReceiptsAndFallbackAcrossInstances|CodexOAuth(ContinuationOwnership|BranchAndToolDependencies|AnonymousSocketAndFallback|MixedVersionAndDirectKeyRotation|ImplicitPrefixAndChangedOptions)|ResolveOpenAIWSExecutionScope|OpenAIWSStateStore_HTTPResponseOwnerPersistsAcrossStoreInstances)$' -count=1
GIN_MODE=release go test -tags=unit -timeout=90s ./internal/config ./internal/handler ./internal/server/middleware -run '^Test(NewAPISharedRelay(YAMLDecoding|OwnerConfiguration)|CodexOAuthUpstreamPublicRoutes|NewAPIAttribution.*)$' -count=1
GIN_MODE=release go test -tags=unit -timeout=90s ./internal/handler -run '^TestCodexOAuthUpstreamPublicRoutes$' -count=1
```

第一条的三个包通过。第二条的配置和签名中间件通过；模拟上游曾对隐藏预热错误上报一个输出 token，公开入口断言因此失败。修正模拟上游后独立执行第三条，结果通过。

### 旧版兼容补丁

在 `git archive da2c61c02 backend` 导出的隔离目录中先对未经修改的基线执行 `git apply --check /绝对路径/openai-oauth-codex-legacy-da2c61c02.patch`。对应用补丁后的基线运行如下命令，均通过。

```sh
GIN_MODE=release go test -tags=unit -timeout=90s ./internal/handler -run '^TestOpenAIResponsesWebSocket_(MixedVersionUnownedParentStopsBeforeScheduling|PreviousResponseIDKindLoggedBeforeAcquireFailure|RejectsMessageIDAsPreviousResponseID)$' -count=1
GIN_MODE=release go test -tags=unit -timeout=90s ./internal/handler -run '^TestOpenAIResponsesWebSocket_MixedVersionLaterParentStopsBeforeUpstream$' -count=1
```

### 历史摘要成本

在 Apple M1 Pro、darwin/arm64 上执行五次每种输入的本地微基准。测量包含 JSON 规范化、按序计算摘要、工具调用 ID 记录与消费。每条数据均为单次操作的测量均值。

| 输入 | 耗时 | 分配字节 | 分配次数 |
|---|---:|---:|---:|
| 32 对函数调用与 256 字节工具输出，合计约 11.8 KB | 236,367 ns | 161,332 | 2,659 |
| 一对函数调用和 1 MiB 工具输出 | 4,769,717 ns | 8,214,720 | 117 |

```sh
GIN_MODE=release go test -tags=unit -timeout=90s ./internal/service -run '^TestCodexOAuthMixedVersionAndDirectKeyRotation$' -bench '^BenchmarkCodexOAuthHistoryDigest$' -benchtime=5x -benchmem -count=1
```

### 回环 HTTP 与 WS 容量对照

执行 `GIN_MODE=release go test -tags=unit -timeout=90s ./internal/handler -run '^TestCodexOAuthLoopbackCapacity$' -v -count=1` 通过。两个策略接收相同的公开 POST/SSE 请求，使用真实回环 HTTP 连接或 WebSocket 连接、相同的本地模拟模型响应、同一版本的鉴权与计量入口。每种策略单独初始化 miniredis。四路并发使用四个独立线程。首有效事件以客户端读到首个 `response.output_text.delta` 为准。分配量取测试进程在整段请求期间的累计分配增量，包括客户端、网关、模拟服务和 Redis 的分配。

| 策略及场景 | 首个有效事件，毫秒 | 本批累计分配，字节 | Redis 命令数 | 设置读取 | 新建 WS / HTTP POST | 预热 / 业务创建 |
|---|---:|---:|---:|---:|---:|---:|
| 旧 HTTP，首轮 | 10.548 | 2,922,272 | 68 | 1 | 0 / 1 | 0 / 1 |
| 新 WS，首轮 | 5.816 | 2,944,232 | 74 | 1 | 1 / 0 | 1 / 1 |
| 旧 HTTP，续轮 | 2.894 | 1,862,104 | 57 | 1 | 0 / 1 | 0 / 1 |
| 新 WS，续轮 | 3.413 | 2,433,856 | 63 | 1 | 0 / 0 | 0 / 1 |
| 旧 HTTP，四路并发 | 5.461 | 8,131,216 | 237 | 4 | 0 / 4 | 0 / 4 |
| 新 WS，四路并发 | 6.166 | 10,505,624 | 257 | 4 | 5 / 0 | 4 / 4 |
| 旧 HTTP，1 MiB 工具输出 | 30.695 | 18,094,736 | 56 | 1 | 0 / 1 | 0 / 1 |
| 新 WS，1 MiB 工具输出 | 41.459 | 40,722,456 | 61 | 1 | 1 / 0 | 0 / 1 |

四路并发的延迟为四个样本的中位数，单请求场景各取一次。连接计数包括池的额外拨号。旧 HTTP 栏统计发送的 POST，底层 HTTP 客户端可复用 TCP 连接。此次大工具输入下，新策略的整个本地进程累计分配约为旧策略的 2.25 倍。该值受模拟端的 JSON 解析和 WS 编解码影响，不能直接按比例换算生产内存上限。测量刻画本地实现开销，未达到测量生产吞吐或延迟分布所需的重复次数与环境。

在业务创建已到达模拟上游时取消 HTTP 客户端，并允许已发出的上游工作结束。轮询 Redis 中用户与账号并发占用，两种策略均观测到归零。自取消至观测归零，旧 HTTP 为 738 µs，新 WS 为 754 µs；该指标包含测试探针调度时间。这个实验使用普通账号并发槽，不覆盖生产出口池长租约的续租与释放时延。

独立输入的存储故障用例执行 `GIN_MODE=release go test -tags=unit -timeout=90s ./internal/service -run '^TestCodexOAuth(AnonymousSocketAndFallback|UnavailableStateStandaloneDelivery|ContinuationOwnership)$' -count=1` 通过。无父且无可信会话线索的独立请求可在 Redis 写失败时交付已经完成的结果，同时放弃发布回执和连接状态。已识别会话无法查询单向回退状态时返回 503。设置存储不可用时完整独立输入使用原有策略；需要新父状态的请求在发送前返回 503。

## NewAPI 与 Sub2 的双仓回环回归

从 Sub2 仓库根目录执行以下命令。先将环境变量 `NEWAPI_DIR` 指向包含 `controller/responses_codex_interop_test.go` 的 NewAPI 工作树。两个测试先完成编译，再通过临时目录交换回环地址与结束信号。各自的退出码都为 0 才算通过。

```sh
(
set -eu
: "${NEWAPI_DIR:?请设置为 NewAPI 源码目录的绝对路径}"
CODEXINTEROP_DIR=$(mktemp -d "${TMPDIR:-/tmp}/codexinterop.XXXXXX")
export CODEXINTEROP_DIR GIN_MODE=release
trap 'rm -rf "$CODEXINTEROP_DIR"' EXIT

go -C backend test -c -tags=unit,codexinterop -o "$CODEXINTEROP_DIR/sub2.test" ./internal/handler
go -C "$NEWAPI_DIR" test -c -tags=codexinterop -o "$CODEXINTEROP_DIR/newapi.test" ./controller
(cd backend/internal/handler && "$CODEXINTEROP_DIR/sub2.test" -test.run '^TestCodexInterprojectSub2$' -test.timeout=120s -test.v) &
sub2_pid=$!
(cd "$NEWAPI_DIR/controller" && "$CODEXINTEROP_DIR/newapi.test" -test.run '^TestCodexInterprojectNewAPI$' -test.timeout=120s -test.v) &
newapi_pid=$!
sub2_status=0
newapi_status=0
wait "$sub2_pid" || sub2_status=$?
wait "$newapi_pid" || newapi_status=$?
echo "Sub2=$sub2_status NewAPI=$newapi_status"
test "$sub2_status" -eq 0 && test "$newapi_status" -eq 0
)
```

2026-12-05 最终执行结果为 `Sub2=0 NewAPI=0`。Sub2 用例耗时 0.15 秒，NewAPI 用例耗时 0.08 秒，均不含编译。NewAPI 使用真实 Responses 控制器、New API 渠道、临时 SQLite 钱包和合成渠道凭据。Sub2 使用真实 Responses handler、签名验证中间件、miniredis 与回环模型模拟端，Sub2 的 simple 测试模式记录用量。

| 请求 | 上游和账本结果 |
|---|---|
| 同步 JSON 和 SSE 各一次 | Sub2 验签两个 POST。客户端各收到一条业务模型结果，累计两条消费记录，每条 500。两个请求的内部预热均对客户端隐藏。 |
| 命名 WS 显式预热 | Sub2 验签一次 WS 握手。客户端收到流 `warm_named` 的完成事件及响应 ID `resp_prewarm_3`，内部确认字段已剥离。钱包和令牌余额与前两条消费之后相同。 |
| 同一 WS 引用预热父响应执行 | 客户端收到流 `business_named` 的业务结果。模拟端观测到父 ID 为 `resp_prewarm_3`，所有模型请求都未携带中继使用的 `stream_id`。三次预热、三次推理、零次 HTTP 回退。最终只有三条各 500 的消费，钱包从 100000 降至 98500，令牌从 3000 降至 1500。 |

### 上游 turn-state 回带隔离

本次将 `x-codex-turn-state` 当作上游产生的不透明值。HTTP 与 WS 的实际发送点都验证它。测试覆盖初始请求夹带任意值、已验证父点同一 turn 的有效值、同线程不同 turn、未声明 turn、重复头、换账号、换出口及同一请求内的重新拨号。Redis 回执只保留摘要。下一帧缺少 turn ID 或携带新 ID 时，无法借入首帧握手的旧值。WS 转 HTTP 将当前帧的投影过的 turn metadata 写入出站头。连接池拒绝复用已带不匹配 opaque 头的旧握手，仍支持在初始裸连接上继续使用服务端新铸造的有效状态。

```sh
GIN_MODE=release go test -tags=unit -timeout=90s ./internal/service -run '^Test(CodexOAuth(VerifiedTurnStateEcho|TurnStateHandshakeReuse|Turn_PrewarmsAndDispatchesOnce)|OpenAIWSConnPool_.*HandshakeCompatibility.*)$' -count=1
GIN_MODE=release go test -tags=unit -timeout=90s ./internal/service ./internal/handler -run '^Test(CodexOAuth(VerifiedTurnStateEcho|TurnStateHandshakeReuse|UpstreamPublicRoutes)|OpenAIWSConnPool_Acquire(ReusesSameStableIdentityWithDifferentTurnMetadata|DoesNotReuseDifferentStableIdentity))$' -count=1
```

两条命令均通过。第二条同时覆盖原有的稳定握手身份约束以及公开 HTTP/WS 入站。

## 验证边界

- 本地测试使用合成的账号与内容。生产签发密钥、实际共享渠道映射、真实 ChatGPT OAuth 出口、生产 Redis 与真实模型吞吐仍需在授权环境验收。
- Redis 跨实例用例连接同一 miniredis 服务。实际 Redis 集群拓扑、故障注入和生产量级资源开销未实测。
- 一个只能记住最近响应的 `store=false` 物理连接已从 A 推进到 B 后，另一分支 C 只有 A 的 ID 和增量时返回 409。提交该分支可验证的完整历史后可以重建。网关在无法确认输出时停止隐式裁剪。
- 摘要微基准未涵盖网络、Redis 往返、加密流量、整体网关吞吐或长期并发压力。未运行全仓测试或上线部署。

## 计量、配额与管理开关

- 真实 PostgreSQL 18.1 与 Redis 8.4 测试容器验证了重复余额扣费、重复订阅扣费及相同账单 ID 的指纹冲突。服务层另外检查了 HTTP 入站经 WS 转发的报表类型、原生 WS 经 HTTP 回退的账单标识、预热免计费和部分用量。限额写入测试覆盖时区不同、相等及晚到的采样。另以真实 PostgreSQL 锁竞争验证两次并发写入后保留较新的样本。
- 管理端测试覆盖缺键默认开启、显式关闭、旧请求省略字段、非法字段类型及界面的开关保存，中英文标签均已补齐。真实长连接在开关双向切换后按下一帧重新决策。连接模式不兼容时收到 1013，重连后启用新策略。
- Go 命令从 Sub2 的 `backend` 执行。Vitest 命令从 `frontend` 执行。部分本地验证使用 `python3 /tmp/sub2-bounded-test.py` 启动以下命令，限制编译与测试总时长为 210 秒。

```sh
go test -tags=integration -v ./internal/repository -run '^TestUsageBillingRepositoryApply_(DeduplicatesBalanceBilling|DeduplicatesSubscriptionBilling|RequestFingerprintConflict)$' -count=1 -timeout=90s
go test -tags=unit ./internal/service ./internal/repository ./internal/handler -run '^(TestCodexOAuthBillingUsesClientTransport|TestCodexReceiptsAndFallbackAcrossInstances|TestOpenAIGatewayServiceRecordUsage_WSModePrefersUpstreamRequestIDOverClientRequestID|TestOpenAISubmitUsageRecordTaskCopiesRequestContext)$' -count=1 -timeout=90s
go test -tags=unit ./internal/repository -run '^TestCodexOAuthQuotaSamplesRespectObservationTime$' -count=1 -timeout=90s
go test -tags=unit ./internal/service ./internal/handler ./internal/handler/admin -run '^(TestCodexOAuth(HTTPFallbackDelivery|Upstream(Setting|Policy|PublicRoutes|AdminSettings))|TestDefaultOpenAIAccountScheduler_IsAccountTransportCompatible_Branches)$' -count=1 -timeout=60s
node_modules/.bin/vitest run src/views/admin/__tests__/SettingsView.spec.ts -t 'the Codex upstream switch'
```

## NewAPI 收费与重试

NewAPI 独立工作树基于 `production/kkrich@5cdd458b9`。将 Sub2 的**实际目标 origin** 同时登记到 NewAPI 归属签名允许列表以及 `KKAI_SUB2_RESPONSES_ORIGINS`（文件配置为 `sub2_responses_origins`）。该选择只授予明确登记且成功签名的目标确认预热及传递执行结果的权限。Sub2 一端还须按上文登记对应共享渠道，才能向该中继发送内部预热确认。

基线复现时，真实 NewAPI WS 接入把一次已确认的显式预热计为 100 个用户配额单位。带 Idempotency-Key 的普通 Responses POST 复用上游连接后，服务端收完请求立即断开，旧 HTTP transport 向同一服务端发出了两次请求。在新版本双渠道测试中，已提交后断连或明确报告执行状态未知时，第一渠道各收到一次，备用渠道收到零次。普通未登记渠道仍能按其配置重试。原生 WS 对无回执断线也向终端报告执行状态未知。源站未确认预热、输出已开始、或来源仅签名而未获 Sub2 授权时，继续按既有政策结算。

从 NewAPI 工作树根目录执行：

```sh
go test ./pkg/kkaiattribution ./controller -run '^(TestSub2Responses(OriginsRequireSignedSubset|WSConfirmedPrewarmSettlement)|TestResponsesWSRequestRunnerUsesExistingMemoryRateLimit)$' -count=1 -timeout=45s
go test ./controller -run '^(TestSub2ResponsesWS(LostReceiptDoesNotReplay|ConfirmedPrewarmSettlement)|TestResponsesWebSocketDisconnectSettlesDeliveredOutputOnce)$' -count=1 -timeout=45s
go test ./controller ./relay/channel -run '^(TestSub2ResponsesNoReplayAcrossChannels|TestImageGatewayTransportRetryBoundaries)$' -v -count=1 -timeout=90s
```


## 故障回归与验证范围

- HTTP/WS 的业务写入不确定、明确的握手回退、命名事件及交错输出、设置与关闭兼容、账本按入站类型分类均已做定向验证。在同一 WebSocket 的第二轮收到明确的 429 时，第一轮保持一次执行，备用账号收到零次业务创建。
- NewAPI 的同一签名目标在收到不透明的 502、504 或已明确标记的执行状态未知时，会停止自动重发。固定价测试覆盖没有 usage 的已确认预热、含非零生成用量的矛盾回执以及后续正常业务的实际扣费。
- 以下命令已通过。其中 race 针对新 WS 回合读写与取消运行。首次冷编译 race 在外层 210 秒上限退出，复跑使用已有编译缓存；持续集成全仓测试未执行。
- 补丁按 Git 补丁格式保留上下文前导空格。代码与文档使用 `git diff --check HEAD` 核对，Sub2 的嵌入补丁独立按上面的干净基线运行 `git apply --check`。

Sub2 后端：

```sh
go test -tags=unit ./internal/service -run '^(TestCodexOAuth(RateLimitEventSample|BillingUsesClientTransport)|TestOpenAIGatewayServiceRecordUsage_(SimpleModeSkipsBillingAfterPersist|DuplicateBillingKeySkipsBillingWithRepo)|TestParseSSEUsageEffectiveTerminalRules|TestBuildCodexUsageExtraUpdates_.*|TestResponsesWSBridgeHistoryConcurrentProcessBudget|TestOpenAIWSHTTPBridge(SharedItemsCountedOnceForLargeFrame|EndOfTurnResizeFailureDropsHistory)|TestOpenAIForward(DoesNotReplayHostedToolsOnReset|RetriesConnectionResetOnlyOnce))$' -count=1 -timeout=90s
go test -tags=unit ./internal/handler -run '^(TestOpenAIGatewayHandlerSubmitOpenAIUsageRecordTask_ImageResultUsesMandatoryFallback|TestOpenAIResponses_Desktop(ContextInHistory|RawHeartbeatHistory)|TestNormalizeCodexDesktopContextRenderers)$' -count=1 -timeout=90s
go test -tags=integration -v ./internal/repository -run '^TestCodexOAuthConcurrentQuotaSamples$' -count=1 -timeout=90s
go test -vet=off -race -tags=unit ./internal/service -run '^TestCodexOAuth(Ingress_DisconnectStopsDispatch|Dispatch_RetriesBeforeCreationOnly|Turn_PrewarmsAndDispatchesOnce)$' -count=1 -timeout=75s
go test -tags=unit ./internal/handler -run '^(TestCodexOAuthUpstreamPublicRoutes|TestOpenAIResponsesWebSocket_CtxPool(LaterTurnFailoverStopsWithoutReplay|UnsafeLaterTurnStopsWithReason))$' -count=1 -timeout=45s
```

NewAPI 根目录：

```sh
go test ./controller ./service -run '^(TestSub2Responses(NoReplayAcrossChannels|WSLostReceiptDoesNotReplay|WSConfirmedPrewarmSettlement)|TestMembership(AcceptedResponseWithoutUsageRemainsUncertain|TruncatedStreamCannotSettleEstimatedPartialUsage|FailedRequestUsageSettlesAgainstOriginalAuthorization))$' -count=1 -timeout=90s
```

### 帧大小和已受理后的 429

测试向两个独立账号记录每一次业务 `response.create`。首个账号先发 `response.created`、再发 429 时，修复前备用账号收到了同一个请求。修复后客户端收到 `upstream_execution_uncertain`，首选和备用账号的业务创建数分别为 1 和 0。首条回执直接拒绝 429 的对照组仍可切换，两个账号各收到一次创建，客户端获得一次成功结果。

对提供方明确拒收的大帧，内部预热或尚未受理的业务可在验证完整输入后走 HTTP。只有依赖父响应的增量时停止。收到 `response.created` 后再报过大、错误指向不同响应、或业务写出后直接断线时，均停止自动重发。客户端显式 `generate=false` 收到大小拒绝时可识别 413，HTTP 推理次数为零。现有本地 WS 响应读取限制和旧桥接阈值各自沿用原用途。

```sh
go test -tags=unit ./internal/handler ./internal/service -run '^(TestCodexOAuthUpstreamPublicRoutes|TestCodexOAuthDispatch_(FrameSizeRejection|ForwardHandshakeFallback)|TestOpenAIResponsesWebSocket_CtxPool(LaterTurnFailoverStopsWithoutReplay|UnsafeLaterTurnStopsWithReason))$' -count=1 -timeout=45s
```

handler 与 service 均通过，分别为 0.117 秒和 0.074 秒（不含编译）。

### NewAPI 已提交请求遇到网关错误

真实 NewAPI 控制器先验证 12 个双渠道场景（0.449 秒），再单独验证第 13 个对照场景（0.122 秒），全部通过。已登记并签名的 Sub2 渠道返回通用 JSON `bad_gateway`、`gateway_timeout`、`server_error` 或无结构的 502/504 时，客户端收到 HTTP 409 和 `upstream_execution_uncertain`，首选渠道收到一次 POST，备用渠道零次。`503 api_error/account_pool_exhausted` 明确表示准入失败，仍可切换备用。状态码或错误类型与准入约定不匹配时停止。策略审核错误保留原状态码和错误码。已签名但未登记为 Sub2 的普通渠道收到 `bad_gateway` 时，备用渠道收到一次 POST 并成功返回。

```sh
GIN_MODE=release TEST_RESPONSES_SQL_DSN= TEST_RESPONSES_LOG_SQL_DSN= go test ./controller -run '^TestSub2ResponsesNoReplayAcrossChannels$' -count=1 -timeout=90s -v
GIN_MODE=release TEST_RESPONSES_SQL_DSN= TEST_RESPONSES_LOG_SQL_DSN= go test ./controller -run '^TestSub2ResponsesNoReplayAcrossChannels$/^signed_ordinary_JSON_gateway$' -count=1 -timeout=90s -v
```

### 最终 Sub2 选测

对照官方 Codex 固定提交 `582e5f8ff3e086b733c1cc86db690fb0cd30bae9` 的响应项比较。回环完成项携带官方定义的 `internal_chat_message_metadata_passthrough`，客户端省略这部分时仍能在已授权连接上发送增量。项 ID、正文与普通 metadata 有变化时发送完整输入。对于携带工具调用记录的原始输入，保守保留相关比较并取消隐式裁剪。测试同时覆盖 OAuth 载荷整形剥去该字段后仍能保留这一判断。[官方响应项比较](https://github.com/openai/codex/blob/582e5f8ff3e086b733c1cc86db690fb0cd30bae9/codex-rs/core/src/client.rs#L570)

```sh
GIN_MODE=release go test -tags=unit -timeout=90s ./internal/service -run '^TestCodexOAuth(OutputItemPrefixMetadata|ImplicitPrefixAndChangedOptions|BranchAndToolDependencies)$' -count=1
GIN_MODE=release GOPROXY=off python3 /tmp/sub2-bounded-test.py go test -json -tags=unit ./internal/service ./internal/handler ./internal/repository -run '^TestCodexOAuth|^TestCodexReceipts' -count=1 -timeout=90s > /tmp/sub2-codex-final-feature.jsonl
```

第一条通过。第二条退出码为 0，核对 JSON 日志，service 通过 21 个测试和 49 个子用例，handler 通过 2 个测试和 4 个子用例，repository 通过 2 个测试和 4 个子用例。最后再次执行双仓回环测试，收到两个 POST、一个 WS 握手、三次预热和三次推理。NewAPI 消费记录为三笔，钱包余额为 98500，令牌余额为 1500。

## 发布准备中的补充检查

生产文本渠道的已登记模型组与其他模型组共用一个 Sub2 用户。归属只匹配登记的 key ID，并继续校验 Sub2 用户与签名来源。未登记 key 不会取得已登记会话的父响应访问权。非 OAuth 请求可按原有续接规则校验，未登记的 OAuth 匿名请求仍须使用可独立执行的输入或已确认的连接内父响应。

```sh
GIN_MODE=release GOPROXY=off python3 /tmp/sub2-bounded-test.py go test -tags=unit -timeout=90s ./internal/service ./internal/handler ./internal/repository -run '^TestCodexOAuth|^TestCodexReceipts|^TestOpenAIResponsesRealHTTPFailover$' -count=1
node_modules/.bin/vitest run src/views/admin/__tests__/SettingsView.spec.ts
```

Go 的三个包和前端 50 项通过。扩大的 Go 包测试最初暴露了既有 API key 断流夹具仍预期每个账号仅一次发送。干净基线重现相同失败，更新断言以覆盖既有单账号 reset 重试。`service` 整包在 90 秒及 180 秒预算分别超时。其已观察到的三组失败 `TestCodexForkKeepsParentPromptCacheKeyUpstream`、`TestForwardAsAnthropic_MissingTerminalAfterClientDisconnectSkipsOpsAndFailover` 和 `TestServerSideSearchRuleAppliesOnlyToGrokAccounts` 均在干净 `da2c61c02` 按原测试重现。`TestAnthropicCompatStreaming_IdleAfterTerminalEventCompletes` 单项通过。整包结果仍未通过，未执行全仓套件。
