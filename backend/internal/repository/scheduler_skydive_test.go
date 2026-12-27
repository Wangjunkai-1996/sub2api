package repository

import (
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestSkydiveSchedulingProjection(t *testing.T) {
	a := service.Account{ID: 1, Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey, Concurrency: 1, Credentials: map[string]any{"base_url": "https://media.example.invalid"}, Extra: map[string]any{"skydive_enabled": true}}
	projected := buildSchedulerMetadataAccount(a)
	require.True(t, projected.SupportsOpenAIEndpointCapability(service.OpenAIEndpointCapabilitySkydive))
	parent := int64(100)
	a.ParentAccountID = &parent
	shadow := buildSchedulerMetadataAccount(a)
	require.False(t, shadow.SupportsOpenAIEndpointCapability(service.OpenAIEndpointCapabilitySkydive))
}
