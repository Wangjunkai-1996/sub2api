package service

import (
	"io"
	"net/http"
	"sync"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
)

type accountEgressUseBody struct {
	body    io.ReadCloser
	release func()
	once    sync.Once
}

func (b *accountEgressUseBody) Read(p []byte) (int, error) {
	n, err := b.body.Read(p)
	if err != nil {
		b.once.Do(b.release)
	}
	return n, err
}

func (b *accountEgressUseBody) Close() error {
	err := b.body.Close()
	b.once.Do(b.release)
	return err
}

func (s *OpenAIGatewayService) SetPluginManager(manager *PluginManager) {
	s.pluginManager = manager
}

// doOpenAIUpstream 只在 OpenAI OAuth 能力绑定已启用时把真实请求交给插件。
// 插件返回标准 http.Response，响应解析、错误映射、SSE 和计费仍由现有核心链处理。
func (s *OpenAIGatewayService) doOpenAIUpstream(original *http.Request, proxyURL string, account *Account) (*http.Response, error) {
	return withOpenAIUpstreamLease(original, account, func(request *http.Request) (resp *http.Response, err error) {
		defer func() {
			// Inspect the final request, including any network trace context clone.
			if request.GetBody == nil {
				original.GetBody = nil
			}
		}()
		if err := takeOpenAIModelDispatch(request.Context(), account.ID); err != nil {
			return nil, err
		}
		if route := openAIHTTPRoute(request.Context()); route != nil {
			if err := route.post.dispatch(request.Context()); err != nil {
				return nil, err
			}
			var sent *openAIPreSendState
			request, sent = trackOpenAIUpstreamSend(request)
			defer func() {
				if explicitHTTPRefusal(resp) || (resp == nil && sent.mayFailover(request.Context(), nil, err)) {
					route.post.refused(request.Context())
				}
			}()
		}
		if s.pluginManager != nil {
			response, handled, err := s.pluginManager.RoundTripOpenAIOAuth(request.Context(), request, proxyURL, account)
			if handled {
				return response, err
			}
		}
		// Plugin dispatch reads the original payload. Compress only normal HTTP
		// transport after the plugin has declined the request.
		if err := applyCodexRequestCompression(request, account); err != nil {
			return nil, MarkHTTPUpstreamRequestNotSent(err)
		}
		if len(s.responsesEgress) > 0 && accountSupportsEgressPoolRuntime(account) && account.SelectedEgress != nil && !openAI429AttemptFromContext(request.Context(), account).Probe() {
			s.responsesEgress.start(request, account.SelectedEgress.RouteID)
		}
		var networkTrace *openAINetworkTrace
		if s.cfg != nil && s.cfg.Gateway.OpenAINetworkTraceEnabled {
			request, networkTrace = startOpenAINetworkTrace(request, account.ID)
		}
		finishImageHTTP := privateImageHTTP.begin(request, "forward")
		response, err := s.httpUpstream.Do(request, proxyURL, account.ID, account.Concurrency)
		finishImageHTTP(response, err)
		if err != nil && response == nil && proxyURL != "" {
			s.observeProxyEOF(request.Context(), account, err)
		}
		if networkTrace != nil {
			networkTrace.log(logger.L(), response, err)
		}
		return response, err
	})
}

// Keep the selected route leased until the response body closes. Video upload
// and cleanup share this lifecycle but are not model dispatches.
func withOpenAIUpstreamLease(request *http.Request, account *Account, send func(*http.Request) (*http.Response, error)) (*http.Response, error) {
	var releaseProbeContext func()
	if request != nil {
		request = request.WithContext(ContextWithSelectedAccountEgress(request.Context(), account))
		if HasOpenAIModelDispatchBudget(request.Context()) {
			// A 307/308 must not silently replay a model POST outside the shared budget.
			request = request.WithContext(WithHTTPUpstreamRedirectsDisabled(request.Context()))
		}
		if probe := openAI429AttemptFromContext(request.Context(), account); probe.Probe() {
			upstreamCtx, release := openAI429ProbeContext(request.Context(), account)
			releaseProbeContext = release
			request = request.WithContext(upstreamCtx)
		}
	}
	var releaseEgressUse func()
	if account != nil && account.SelectedEgress != nil && account.SelectedEgress.Lease != nil {
		var err error
		releaseEgressUse, err = account.SelectedEgress.Lease.AcquireUse()
		if err != nil {
			if releaseProbeContext != nil {
				releaseProbeContext()
			}
			return nil, err
		}
	}
	releaseUse := func() {
		if releaseEgressUse != nil {
			releaseEgressUse()
		}
		if releaseProbeContext != nil {
			releaseProbeContext()
		}
	}
	response, err := send(request)
	if releaseEgressUse == nil && releaseProbeContext == nil {
		return response, err
	}
	if err != nil || response == nil || response.Body == nil {
		releaseUse()
		return response, err
	}
	response.Body = &accountEgressUseBody{body: response.Body, release: releaseUse}
	return response, nil
}

// doOpenAIAccountTestUpstream 让 OpenAI OAuth 账号测试与真实转发使用同一插件路径。
// API Key 和未命中插件的账号保持各自原有的 HTTPUpstream 行为。
func (s *AccountTestService) doOpenAIAccountTestUpstream(
	request *http.Request,
	proxyURL string,
	account *Account,
	useTLSFallback bool,
) (*http.Response, error) {
	if s.pluginManager != nil {
		response, handled, err := s.pluginManager.RoundTripOpenAIOAuth(request.Context(), request, proxyURL, account)
		if handled {
			return response, err
		}
	}
	if useTLSFallback {
		return s.httpUpstream.DoWithTLS(
			request,
			proxyURL,
			account.ID,
			account.Concurrency,
			s.tlsFPProfileService.ResolveTLSProfile(account),
		)
	}
	return s.httpUpstream.Do(request, proxyURL, account.ID, account.Concurrency)
}
