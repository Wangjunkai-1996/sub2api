//go:build unit

package handler

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

type pausedCyberAuditRepo struct {
	captureModerationRepo
	entered, resume chan struct{}
}

func (r *pausedCyberAuditRepo) CreateLog(ctx context.Context, entry *service.ContentModerationLog) error {
	close(r.entered)
	select {
	case <-r.resume:
	case <-ctx.Done():
		return ctx.Err()
	}
	return r.captureModerationRepo.CreateLog(ctx, entry)
}

func TestCyberOpsDurationFrozenBeforeAsyncAudit(t *testing.T) {
	setupOpsErrorLogTestQueue(t, 1)
	t.Cleanup(func() { resetOpsErrorLoggerStateForTest(t) })
	repo := &pausedCyberAuditRepo{entered: make(chan struct{}), resume: make(chan struct{})}
	cm := service.NewContentModerationService(&staticHandlerSettingRepo{values: map[string]string{service.SettingKeyRiskControlEnabled: "true"}}, repo, nil, nil, nil, nil, nil, nil)
	t.Cleanup(cm.Stop)
	h := &OpenAIGatewayHandler{contentModerationService: cm, opsService: service.NewOpsService(&ingressRejectOpsRepo{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)}
	c := newTestGinContextWithRequest()
	c.Set(opsRequestDurationMsKey, int64(111))
	service.MarkOpsCyberPolicy(c, service.CyberPolicyMark{Code: "cyber_policy", Message: "blocked", UpstreamStatus: 403})
	h.recordCyberPolicyIfMarked(c, &service.APIKey{ID: 21, User: &service.User{ID: 77}}, nil, nil, "gpt-5", false, nil, service.ChannelUsageFields{}, "")
	select {
	case <-repo.entered:
	case <-time.After(2 * time.Second):
		close(repo.resume)
		t.Fatal("audit did not start")
	}
	// Simulate Gin reusing this request while the asynchronous writer is paused.
	c.Set(opsRequestDurationMsKey, int64(999))
	close(repo.resume)
	select {
	case job := <-opsErrorLogQueue:
		require.NotNil(t, job.entry.DurationMs)
		require.Equal(t, int64(111), *job.entry.DurationMs)
	case <-time.After(2 * time.Second):
		t.Fatal("no ops entry")
	}
}
