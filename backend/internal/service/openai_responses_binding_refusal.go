package service

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/kkaiattribution"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

func independentResponsesQuestion(frame []byte) bool {
	input := parseRawJSONView(frame).Get("input")
	return (input.Type == gjson.String && strings.TrimSpace(input.Str) != "") ||
		(input.IsArray() && input.Get("#").Int() == 1 && input.Get("0.role").Str == "user" && openAIWSIndependentContent(input.Get("0.content")))
}

func requiresPrivateResponsesHistory(ctx context.Context) bool {
	r := openAIHTTPRoute(ctx)
	return r != nil && r.history.pinnedOnly
}

func (r *openAIWSReconnectRoute) requiresBoundSelection() bool {
	if r == nil || r.pin.bindingID() == "" {
		return false
	}
	if r.httpAffinityOnly && !r.portable {
		return true
	}
	return r.pin.confirmed() && (r.history.pinnedOnly || r.pinnedBatch != "" || strings.Contains(r.observed.Revision, "/tools/"))
}

// Entering any sender permanently disqualifies this request, even if a
// transport later reports a refusal and restores its previous route.
func MarkResponsesForwardStarted(ctx context.Context) {
	if r := openAIHTTPRoute(ctx); r != nil {
		r.post.forwardStarted = true
	}
}

// Keep the original scheduling error for all callers except a verified
// HTTP continuation. A snapshot miss, temporary quarantine or capacity
// error alone says nothing about the duration of the unavailability.
var errResponsesBindingCooling = errors.New("original responses binding in extended cooldown")

func (s *OpenAIGatewayService) boundResponsesFailure(ctx context.Context, r *openAIWSReconnectRoute, cause error) error {
	if cause == nil || r == nil || r.post == nil || !r.post.verifiedPinned || !r.requiresBoundSelection() || r.portable ||
		r.post.forwardStarted || s.accountRepo == nil || ctx.Err() != nil ||
		errors.Is(cause, ErrOpenAIWSReconnectRejected) || errors.Is(cause, ErrOpenAI429RecoveryUnavailable) ||
		errors.Is(cause, context.Canceled) || errors.Is(cause, context.DeadlineExceeded) {
		return cause
	}
	// Only errors from admission on the exact pinned account qualify.
	// A live attempt is permission to send, never evidence of cooldown.
	var cooling *OpenAI429CooldownError
	if !errors.As(cause, &cooling) && !errors.Is(cause, ErrAccountEgressNoRoute) &&
		!errors.Is(cause, ErrNoAvailableAccounts) && !errors.Is(cause, ErrAccountEgressUnavailable) &&
		!errors.Is(cause, ErrAccountEgressCapacityFull) {
		return cause
	}
	now := time.Now()
	a, err := s.accountRepo.GetByID(ctx, r.pin.AccountID)
	if err != nil || a == nil || a.ID != r.pin.AccountID || !a.IsOpenAIOAuth() ||
		findAccountEgressBindingByID(a, r.pin.bindingID(), r.pin.RouteID) == nil {
		return cause
	}
	// Leave shorter cooldowns on the normal retry path. A peer may
	// temporarily remember a refusal, so require a longer horizon.
	horizon := time.Now().Add(30 * time.Second)
	if (a.RateLimitResetAt != nil && a.RateLimitResetAt.After(horizon)) ||
		(cooling != nil && now.Add(cooling.RetryAfter).After(horizon)) {
		return errors.Join(cause, errResponsesBindingCooling)
	}
	return cause
}

// WriteResponsesBindingRefusal is used only at terminal selection failure.
// Release the exact execution owner before acknowledging non-dispatch.
// The deferred owner cleanup also compares the token, never a successor.
func WriteResponsesBindingRefusal(ctx context.Context, c *gin.Context, err error, started bool) bool {
	if !errors.Is(err, errResponsesBindingCooling) || c == nil || started || c.Writer.Written() || ctx.Err() != nil {
		return false
	}
	r := openAIHTTPRoute(ctx)
	if r == nil || !r.requiresBoundSelection() || !r.post.verifiedPinned || r.portable ||
		r.post.forwardStarted || r.post.pending != nil || r.post.current.Owner == "" ||
		r.post.current.Revision != r.observed.Revision || r.post.current.bindingID() != r.pin.bindingID() {
		return false
	}
	raw, _ := c.Get(kkaiattribution.ResponsesRefusalHeader)
	sign, ok := raw.(func() string)
	if !ok {
		return false
	}
	proof := sign()
	if proof == "" {
		return false
	}
	// Route CAS requires a nonempty owner. Check the whole snapshot,
	// then use the existing owner-token cancellation primitive.
	if r.post.swap(ctx, r.post.current) != nil {
		return false
	}
	cacheCtx, cancel := withOpenAIWSStateStoreRedisTimeout(ctx)
	defer cancel()
	removed, releaseErr := r.store.routes.CompareAndDeleteOpenAIResponsesSessionWindow(cacheCtx, r.key.groupID, r.post.keys.OwnerWindow, []byte(r.post.current.Owner))
	if releaseErr != nil || !removed {
		return false
	}
	c.Header(kkaiattribution.ResponsesRefusalHeader, proof)
	c.Data(http.StatusBadRequest, "application/json", []byte(kkaiattribution.ResponsesRefusalBody))
	return true
}
