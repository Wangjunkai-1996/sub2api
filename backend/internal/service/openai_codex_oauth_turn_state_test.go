//go:build unit

package service

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestCodexOAuthVerifiedTurnStateEcho(t *testing.T) {
	s, key, a := newCodexSessionTest()
	ctx := context.Background()
	const state = "opaque-upstream-private"
	root := []byte(`{"model":"gpt","client_metadata":{"turn_id":"one"},"input":["root"]}`)
	c := codexTestRequest(53, "thread")
	ctx = c.Request.Context()
	c.Request.Header.Set(openAIWSTurnStateHeader, state)
	require.NoError(t, s.BeginCodexOAuthTurn(ctx, c, key, key.UserID, root, false))
	_, err := s.prepareCodexOAuthTurn(ctx, c, a, root, "")
	require.NoError(t, err)
	build := func(c *gin.Context, a *Account, body []byte) string {
		req, err := s.buildUpstreamRequest(c.Request.Context(), c, a, body, "synthetic", true, "", true)
		require.NoError(t, err)
		return req.Header.Get(openAIWSTurnStateHeader)
	}
	require.Empty(t, build(c, a, root))
	s.observeCodexEcho(ctx, c, a, state)
	require.Equal(t, state, build(c, a, root), "in-flight retry may echo authentic upstream state")
	require.NoError(t, s.completeCodexOAuthTurn(ctx, c, a, "resp_A", "", nil))
	store := s.cache.(*codexSessionTestCache)
	for _, raw := range store.state {
		require.NotContains(t, raw, state)
	}
	for _, tc := range []struct {
		name, id, echo string
		account        int64
		want           string
	}{
		{"verified", "one", state, a.ID, state}, {"changed_turn", "two", state, a.ID, ""}, {"missing_turn", "", state, a.ID, ""}, {"tampered_echo", "one", "unknown", a.ID, ""}, {"changed_account", "one", state, a.ID + 1, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := codexTestRequest(53, "thread")
			c.Request.Header.Set(openAIWSTurnStateHeader, tc.echo)
			body := []byte(`{"previous_response_id":"resp_A","input":["root","child"],"client_metadata":{"turn_id":"` + tc.id + `"}}`)
			require.NoError(t, s.BeginCodexOAuthTurn(c.Request.Context(), c, key, key.UserID, body, false))
			acct := *a
			acct.ID = tc.account
			_, err := s.prepareCodexOAuthTurn(c.Request.Context(), c, &acct, body, "")
			require.NoError(t, err)
			require.Equal(t, tc.want, build(c, &acct, body))
			if tc.want != "" {
				c.Request.Header.Add(openAIWSTurnStateHeader, "duplicate")
				require.Empty(t, build(c, &acct, body))
				c.Request.Header.Set(openAIWSTurnStateHeader, tc.echo)
				proxy := int64(21)
				acct.ProxyID = &proxy
				require.Empty(t, build(c, &acct, body))
			}
		})
	}
	c = codexTestRequest(53, "thread")
	ctx = c.Request.Context()
	c.Request.Header.Set(openAIWSTurnMetadataHeader, `{"turn_id":"one"}`)
	c.Request.Header.Set(openAIWSTurnStateHeader, state)
	require.NoError(t, s.BeginCodexOAuthTurn(ctx, c, key, key.UserID, []byte(`{"previous_response_id":"resp_A"}`), true))
	require.Equal(t, state, s.authorizedCodexEcho(ctx, c, a))
	for _, frame := range []string{`{"client_metadata":{"x-codex-turn-metadata":"{\"turn_id\":\"next\"}"},"previous_response_id":"resp_A"}`, `{"previous_response_id":"resp_A"}`} {
		require.NoError(t, s.BeginCodexOAuthTurn(ctx, c, key, key.UserID, []byte(frame), true))
		require.Empty(t, s.authorizedCodexEcho(ctx, c, a), "a later frame cannot borrow the Upgrade turn_id")
	}
	// A native turn falling back to HTTP must send the current frame's
	// projected metadata, not the handshake metadata recorded on the Gin request.
	next := []byte(`{"model":"gpt","input":["fresh"],"client_metadata":{"x-codex-turn-metadata":"{\"turn_id\":\"fresh\"}"}}`)
	require.NoError(t, s.BeginCodexOAuthTurn(ctx, c, key, key.UserID, next, true))
	_, err = s.prepareCodexOAuthTurn(ctx, c, a, next, "")
	require.NoError(t, err)
	req, err := s.buildUpstreamRequest(ctx, c, a, next, "synthetic", true, "", true)
	require.NoError(t, err)
	require.JSONEq(t, `{"turn_id":"fresh"}`, req.Header.Get(openAIWSTurnMetadataHeader))
	require.Empty(t, req.Header.Get(openAIWSTurnStateHeader))
	// Values read on a different independent request must be discarded even if
	// the client reuses thread, turn ID and an authentic-looking blob.
	require.NoError(t, s.BeginCodexOAuthTurn(ctx, c, key, key.UserID, root, false))
	require.Empty(t, s.authorizedCodexEcho(ctx, c, a))
}

func TestCodexOAuthTurnStateHandshakeReuse(t *testing.T) {
	h := make(http.Header)
	h.Set(openAIWSTurnStateHeader, "real")
	strict := openAIWSAcquireRequest{protectCodexTurnState: true, Headers: h}
	bare := strict
	bare.Headers = nil
	conn := &openAIWSConn{handshakeHeaders: h, handshakeCompatibility: bare.handshakeCompatibility()}
	require.True(t, conn.matchesHandshakeCompatibility(strict.handshakeCompatibility()))
	cloned := h.Clone()
	cloned.Set(openAIWSTurnStateHeader, "forged")
	strict.Headers = cloned
	require.False(t, conn.matchesHandshakeCompatibility(strict.handshakeCompatibility()))
	conn.handshakeCompatibility = strict.handshakeCompatibility()
	require.False(t, conn.matchesHandshakeCompatibility(bare.handshakeCompatibility()))
	require.Empty(t, singleCodexState(http.Header{http.CanonicalHeaderKey(openAIWSTurnStateHeader): []string{strings.Repeat("x", 8193)}}))
}
