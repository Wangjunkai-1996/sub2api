package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/google/uuid"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const OpenAIEndpointCapabilitySkydive OpenAIEndpointCapability = "skydive"

// The internal caller is the trusted media worker. The end user never supplies SDP.
type SkydiveOffer struct {
	Session struct {
		Type string `json:"type"`
	} `json:"session"`
	Transport struct {
		Type string `json:"type"`
		SDP  string `json:"sdp"`
	} `json:"transport"`
}

func ValidSkydiveOffer(raw []byte) bool {
	var v SkydiveOffer
	return len(raw) <= 256<<10 && json.Unmarshal(raw, &v) == nil && v.Session.Type == "skydive" &&
		v.Transport.Type == "webrtc" && strings.HasPrefix(v.Transport.SDP, "v=0")
}

func (s *OpenAIGatewayService) skydiveBase(a *Account) (string, error) {
	if a == nil || !a.SupportsOpenAIEndpointCapability(OpenAIEndpointCapabilitySkydive) || !a.IsModelSupported("skydive") {
		return "", ErrLiveUnavailable
	}
	base, err := s.validateUpstreamBaseURL(a.GetCredential("base_url"))
	u, parseErr := url.Parse(base)
	if err != nil || parseErr != nil || u.Scheme != "https" || u.User != nil || u.Host == "" || u.RawQuery != "" || u.Fragment != "" || a.GetOpenAIApiKey() == "" {
		return "", ErrLiveUnavailable
	}
	return base, nil
}

// SkydiveReady checks configuration only. No account slot is acquired and no
// request goes to a provider. The scheduler rechecks capacity on actual start.
func (s *OpenAIGatewayService) SkydiveReady(ctx context.Context, group *int64) bool {
	if group == nil || *group <= 0 || s == nil || s.cfg == nil || s.cfg.UsesSharedSimpleModePool() {
		return false
	}
	candidates, err := s.listSchedulableAccounts(ctx, group, PlatformOpenAI)
	if err != nil {
		return false
	}
	for i := range candidates {
		a := &candidates[i]
		if a.IsSchedulable() {
			if _, err := s.skydiveBase(a); err == nil {
				return true
			}
		}
	}
	return false
}

func (s *OpenAIGatewayService) ServeSkydiveLease(ctx context.Context, group *int64, offer []byte, publish func([]byte) error) error {
	if group == nil || *group <= 0 || s.cfg == nil || s.cfg.UsesSharedSimpleModePool() || !ValidSkydiveOffer(offer) {
		return ErrLiveUnavailable
	}
	sel, _, err := s.SelectAccountWithSchedulerForCapability(ctx, group, "", uuid.NewString(), "skydive", nil, OpenAIUpstreamTransportHTTPSSE, OpenAIEndpointCapabilitySkydive, false, false, false)
	if sel != nil && sel.ReleaseFunc != nil {
		defer sel.ReleaseFunc()
	}
	if err != nil || sel == nil || !sel.Acquired || sel.ReleaseFunc == nil || sel.Account == nil {
		return ErrLiveConcurrencyFull
	}
	a := sel.Account
	if err = checkAccountModerationHook(ctx, a.ID); err != nil {
		return err
	}
	base, err := s.skydiveBase(a)
	if err != nil {
		return err
	}
	ctx = ContextWithSelectedAccountEgress(ctx, a)
	reqCtx, cancel := context.WithTimeout(ctx, 18*time.Second)
	defer cancel()
	reqCtx = WithHTTPUpstreamRedirectsDisabled(WithHTTPUpstreamProfile(reqCtx, HTTPUpstreamProfileOpenAI))
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, strings.TrimRight(base, "/")+"/realtime/sd", bytes.NewReader(offer))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+a.GetOpenAIApiKey())
	resp, err := s.doOpenAIUpstream(req, resolveAccountProxyURL(a), a)
	if err != nil {
		return ErrLiveUnavailable
	}
	defer resp.Body.Close()
	if resp.StatusCode != 201 {
		return ErrLiveUnavailable
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 256<<10+1))
	if err != nil || len(data) > 256<<10 {
		return ErrLiveUnavailable
	}
	var answer struct {
		Session struct {
			ID string `json:"id"`
		} `json:"session"`
		Transport struct {
			Type string `json:"type"`
			SDP  string `json:"sdp"`
		} `json:"transport"`
	}
	if json.Unmarshal(data, &answer) != nil || answer.Session.ID == "" || answer.Transport.Type != "webrtc" || !strings.HasPrefix(answer.Transport.SDP, "v=0") {
		return errors.New("invalid media answer")
	}
	clean, err := json.Marshal(answer)
	if err != nil {
		return err
	}
	if err = publish(clean); err != nil {
		return err
	}
	// Hold the same scheduler slot until the authenticated gateway disconnects.
	ticks := time.NewTicker(2 * time.Second)
	defer ticks.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticks.C:
			if sel.Egress != nil && (sel.Egress.Lease == nil || sel.Egress.Lease.RefreshWithinSafetyWindow(ctx) != nil) {
				return ErrLiveUnavailable
			}
			if err = publish([]byte("{}")); err != nil {
				return err
			}
		}
	}
}
