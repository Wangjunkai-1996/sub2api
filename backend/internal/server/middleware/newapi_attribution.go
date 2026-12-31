package middleware

import (
	"context"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/pkg/kkaiattribution"
	"github.com/Wei-Shaw/sub2api/internal/pkg/wsttft"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
)

type attributionNonces struct{ client *redis.Client }

func (s attributionNonces) Reserve(ctx context.Context, nonce string, expiresAt time.Time) (bool, error) {
	ttl := time.Until(expiresAt)
	if ttl <= 0 {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return s.client.SetNX(ctx, "newapi:attribution:nonce:"+nonce, "1", ttl).Result()
}

// NewAPIAttribution verifies relay identities on text and signed image requests. Internal
// attribution headers are removed from every request before any upstream relay.
func NewAPIAttribution(cfg config.NewAPIAttributionConfig, client *redis.Client) (gin.HandlerFunc, error) {
	if len(cfg.Origins) != 0 || cfg.Secret != "" {
		if client == nil {
			return nil, kkaiattribution.ErrInvalidConfiguration
		}
	}
	return newAPIAttribution(cfg, attributionNonces{client: client})
}

func newAPIAttribution(cfg config.NewAPIAttributionConfig, nonces kkaiattribution.NonceStore) (gin.HandlerFunc, error) {
	var verifier *kkaiattribution.Verifier
	var origins []*url.URL
	if len(cfg.Origins) != 0 || cfg.Secret != "" {
		var err error
		verifier, err = kkaiattribution.NewVerifier(cfg.Origins, cfg.Secret, nonces)
		if err != nil {
			return nil, kkaiattribution.ErrInvalidConfiguration
		}
		for _, origin := range cfg.Origins {
			parsed, err := url.Parse(strings.TrimSpace(origin))
			if err != nil {
				return nil, kkaiattribution.ErrInvalidConfiguration
			}
			origins = append(origins, parsed)
		}
	}
	return func(c *gin.Context) {
		c.Request.Header.Del(kkaiattribution.ResponsesRefusalHeader)
		present := len(c.Request.Header.Values(kkaiattribution.LegacyTokenNameHeader)) != 0
		for _, name := range kkaiattribution.HeaderNames() {
			present = present || len(c.Request.Header.Values(name)) != 0
		}
		path := strings.TrimRight(c.Request.URL.Path, "/")
		verifyRoute := strings.HasSuffix(path, "/messages") || strings.HasSuffix(path, "/responses") || strings.Contains(path, "/responses/") || strings.HasSuffix(path, "/chat/completions")
		switch path {
		case "/v1/images/generations", "/images/generations", "/v1/images/edits", "/images/edits":
			// Older image relays may send unsigned labels. Strip them as usual.
			// A signing header opts the request into full envelope verification.
			verifyRoute = c.Request.Method == http.MethodPost && (c.Request.Header.Values(kkaiattribution.VersionHeader) != nil ||
				c.Request.Header.Values(kkaiattribution.SignatureHeader) != nil ||
				c.Request.Header.Values(kkaiattribution.NonceHeader) != nil ||
				c.Request.Header.Values(kkaiattribution.TimestampHeader) != nil)
		}
		if verifier == nil || !present || !verifyRoute {
			stripNewAPIAttributionHeaders(c.Request.Header)
			c.Next()
			return
		}
		request := c.Request.Clone(c.Request.Context())
		stripNewAPIAttributionHeaders(c.Request.Header)
		// The router rewrites Host and may remove the port. Reconstruct only from
		// explicitly configured origins for this receiver; never trust forwarded
		// headers. The original origin, path/query and method remain HMAC-bound.
		for _, origin := range origins {
			target := *request.URL
			target.Scheme, target.Host = origin.Scheme, origin.Host
			request.URL, request.Host = &target, origin.Host
			claims, err := verifier.VerifyRequest(request.Context(), request)
			if err != nil || claims.UserID <= 0 {
				continue
			}
			if request.Method == http.MethodPost && path == "/v1/responses" {
				nonce := request.Header.Get(kkaiattribution.NonceHeader)
				c.Set(kkaiattribution.ResponsesRefusalHeader, func() string { return verifier.ResponsesRefusal(nonce) })
			}
			if request.Method == http.MethodGet && strings.HasSuffix(path, "/responses") {
				nonce := request.Header.Get(kkaiattribution.NonceHeader)
				if request.Header.Get(kkaiattribution.WSInterruptHeader) == "1" {
					c.Set(kkaiattribution.WSInterruptHeader, kkaiattribution.WSInterruptField(nonce))
				}
				if request.Header.Get(wsttft.Header) == "1" {
					c.Set(wsttft.Header, wsttft.Field(nonce))
				}
				c.Set(wsNotSentKey, func(turn int) string { return verifier.WSNotSent(nonce, turn) })
			}
			ctx := context.WithValue(c.Request.Context(), ctxkey.NewAPIUserID, int64(claims.UserID))
			ctx = context.WithValue(ctx, ctxkey.NewAPITokenID, int64(claims.TokenID))
			ctx = context.WithValue(ctx, ctxkey.NewAPIOrigin, origin.String())
			ctx = context.WithValue(ctx, ctxkey.NewAPIRequestID, claims.RequestID)
			c.Request = c.Request.WithContext(ctx)
			c.Next()
			return
		}
		AbortWithError(c, http.StatusBadRequest, "INVALID_NEWAPI_ATTRIBUTION", "Invalid NewAPI user identity signature")
	}, nil
}

func stripNewAPIAttributionHeaders(headers http.Header) {
	for name := range headers {
		if strings.HasPrefix(strings.ToLower(name), "x-newapi-") {
			delete(headers, name)
		}
	}
}

const wsNotSentKey = "kkai.verified_ws_not_sent"

// NewAPIWSNotSentReason is used only at the downstream close boundary.
// Unsigned clients receive the original public reason.
func NewAPIWSNotSentReason(c *gin.Context, turn int, fallback string) string {
	if turn > 0 {
		value, _ := c.Get(wsNotSentKey)
		if sign, ok := value.(func(int) string); ok {
			if proof := sign(turn); proof != "" {
				return proof
			}
		}
	}
	return fallback
}
