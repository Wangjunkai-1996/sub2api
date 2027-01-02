//go:build unit

package handler

import (
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	coderws "github.com/coder/websocket"
)

func TestWSTurnChannelPolicy(t *testing.T) {
	for _, mode := range []string{service.OpenAIWSIngressModeCtxPool, service.OpenAIWSIngressModePassthrough} {
		for _, source := range []string{service.BillingModelSourceRequested, service.BillingModelSourceChannelMapped, service.BillingModelSourceUpstream} {
			t.Run(mode+"/"+source, func(t *testing.T) {
				runOpenAIResponsesWebSocketUsageLogCase(t, openAIResponsesWSUsageLogCase{
					ingressMode: mode, firstPayload: `{"type":"response.create","model":"gpt-5.4","input":"first"}`,
					secondPayload:      `{"type":"response.create","model":"gpt-5.5","input":"second"}`,
					billingModelSource: source, restrictTo: []string{"gpt-5.4"},
					secondTurnCloseExpected: true, closeReason: "not enabled in this channel",
				})
			})
		}
	}
}

func TestWSTurnStopsAfterAccountDisabled(t *testing.T) {
	for _, mode := range []string{service.OpenAIWSIngressModeCtxPool, service.OpenAIWSIngressModePassthrough} {
		t.Run(mode, func(t *testing.T) {
			runOpenAIResponsesWebSocketUsageLogCase(t, openAIResponsesWSUsageLogCase{
				ingressMode: mode, firstPayload: `{"type":"response.create","model":"gpt-5.4","input":"first"}`,
				secondPayload:     `{"type":"response.create","model":"gpt-5.4","input":"second"}`,
				disableAfterFirst: true, secondTurnCloseExpected: true, closeStatus: coderws.StatusTryAgainLater, closeReason: "account unavailable",
			})
		})
	}
}

func TestWSTurnChannelSessionAndAliases(t *testing.T) {
	runOpenAIResponsesWebSocketUsageLogCase(t, openAIResponsesWSUsageLogCase{
		ingressMode:        service.OpenAIWSIngressModePassthrough,
		firstPayload:       `{"type":"response.create","model":"gpt-5.4"}`,
		midPayload:         `{"type":"session.update","session":{"model":"gpt-5.5"}}`,
		secondPayload:      `{"type":"response.create","input":"second"}`,
		billingModelSource: service.BillingModelSourceRequested, restrictTo: []string{"gpt-5.4"},
		secondTurnCloseExpected: true, closeReason: "not enabled in this channel",
	})
	for _, mode := range []string{service.OpenAIWSIngressModeCtxPool, service.OpenAIWSIngressModePassthrough} {
		t.Run(mode, func(t *testing.T) {
			// The channel bills gpt-5.1 as a known alias of gpt-5.4.
			runOpenAIResponsesWebSocketUsageLogCase(t, openAIResponsesWSUsageLogCase{
				ingressMode:        mode,
				firstPayload:       `{"type":"response.create","model":"gpt-5.4"}`,
				secondPayload:      `{"type":"response.create","model":"gpt-5.1","input":"second"}`,
				billingModelSource: service.BillingModelSourceRequested, restrictTo: []string{"gpt-5.4"},
			})
		})
	}
}

func TestWSRetryStopsAfterAccountDisabled(t *testing.T) {
	runOpenAIResponsesWebSocketUsageLogCase(t, openAIResponsesWSUsageLogCase{
		ingressMode:            service.OpenAIWSIngressModeCtxPool,
		firstPayload:           `{"type":"response.create","model":"gpt-5.4","input":"first"}`,
		disableOnCapacityError: true, closeStatus: coderws.StatusTryAgainLater, closeReason: "account unavailable",
	})
}
