//go:build unit

package service

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

type codexSessionTestCache struct {
	stubGatewayCache
	state   map[string]string
	readErr error
}

func (m *codexSessionTestCache) ReadCodexState(ctx context.Context, key string) (string, error) {
	return m.state[key], m.readErr
}
func (m *codexSessionTestCache) CommitCodexState(ctx context.Context, key, val, h, exp, next string, ttl time.Duration) error {
	if m.readErr != nil {
		return m.readErr
	}
	if old := m.state[key]; old != "" {
		if old == val {
			return nil
		}
		return errors.New("conflict")
	}
	m.state[key] = val
	if h != "" {
		if m.state[h] != exp {
			next = "!"
		}
		m.state[h] = next
	}
	return nil
}
func (m *codexSessionTestCache) CodexHTTPFallback(ctx context.Context, key string, mark bool, _ time.Duration) (bool, error) {
	if mark {
		m.state[key] = "1"
	}
	return m.state[key] != "", m.readErr
}
func newCodexSessionTest() (*OpenAIGatewayService, *APIKey, *Account) {
	cfg := &config.Config{}
	cfg.Gateway.NewAPIAttribution = config.NewAPIAttributionConfig{
		SharedRelays: []config.NewAPISharedRelay{{Namespace: "main", Origin: "https://sub.example", UserID: 20, APIKeyIDs: []int64{12, 13}}}, DirectGroupIDs: []int64{8},
	}
	group := int64(8)
	return &OpenAIGatewayService{cfg: cfg, cache: &codexSessionTestCache{state: map[string]string{}}}, &APIKey{ID: 12, UserID: 20, GroupID: &group}, &Account{ID: 30, Type: AccountTypeOAuth, Platform: PlatformOpenAI, Concurrency: 1}
}
func codexTestRequest(uid int64, thread string) *gin.Context {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	ctx := context.WithValue(context.Background(), codexOAuthSettingKey{}, codexOAuthOn)
	if uid > 0 {
		ctx = context.WithValue(ctx, ctxkey.NewAPIUserID, uid)
		ctx = context.WithValue(ctx, ctxkey.NewAPIOrigin, "https://sub.example")
	}
	c.Request = httptest.NewRequest("POST", "/v1/responses", nil).WithContext(ctx)
	if thread != "" {
		c.Request.Header.Set("Thread-Id", thread)
	}
	return c
}

func TestCodexOAuthContinuationOwnership(t *testing.T) {
	s, key, a := newCodexSessionTest()
	root := []byte(`{"input":["a"]}`)
	child := []byte(`{"previous_response_id":"resp_A","input":["b"]}`)
	c := codexTestRequest(53, "window")
	require.NoError(t, s.BeginCodexOAuthTurn(c.Request.Context(), c, key, key.UserID, root, false))
	currentCodexTurn(c).physical = &openAIWSConn{id: "first"}
	_, err := s.prepareCodexOAuthTurn(c.Request.Context(), c, a, root, "first")
	require.NoError(t, err)
	require.NoError(t, s.completeCodexOAuthTurn(c.Request.Context(), c, a, "resp_A", "first", nil))
	for _, tc := range []struct {
		name       string
		uid, keyID int64
		want       error
	}{
		{"same_user_rotated_key", 53, 13, nil}, {"other_relay_user", 54, 12, errCodexHidden},
		{"unsigned_shared", 0, 12, errCodexHidden},
		{"signed_unregistered_key", 53, 99, errCodexHidden},
		{"unsigned_unregistered_key", 0, 99, errCodexHidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := codexTestRequest(tc.uid, "window")
			k := *key
			k.ID = tc.keyID
			err := s.BeginCodexOAuthTurn(c.Request.Context(), c, &k, k.UserID, child, false)
			require.ErrorIs(t, err, tc.want)
		})
	}
	c = codexTestRequest(53, "window")
	s.cache.(*codexSessionTestCache).readErr = errors.New("offline")
	require.ErrorIs(t, s.BeginCodexOAuthTurn(c.Request.Context(), c, key, key.UserID, child, false), errCodexState)
}

func TestCodexOAuthUnregisteredKeysRetainLegacyContinuation(t *testing.T) {
	s, key, oauth := newCodexSessionTest()
	apiKey := &Account{ID: 31, Platform: PlatformOpenAI, Type: AccountTypeAPIKey}
	child := []byte(`{"previous_response_id":"resp_legacy","input":["b"]}`)
	for _, tc := range []struct {
		name        string
		verifiedUID int64
		keyUserID   int64
	}{
		{"shared_user_signed", 53, key.UserID},
		{"shared_user_unsigned", 0, key.UserID},
		{"other_user_signed", 53, 21},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := *key
			k.ID, k.UserID = 99, tc.keyUserID
			c := codexTestRequest(tc.verifiedUID, "window")
			ctx := c.Request.Context()
			require.NoError(t, s.BeginCodexOAuthTurn(ctx, c, &k, k.UserID, child, false))
			require.Empty(t, currentCodexTurn(c).owner)
			require.False(t, currentCodexTurn(c).direct)
			require.Empty(t, codexScopedSession(c))
			require.False(t, CodexOAuthParentAuthorized(c))
			require.Equal(t, "resp_legacy", CodexOAuthRoutingParent(c, "resp_legacy"))
			require.NoError(t, s.CheckCodexOAuthSelected(ctx, c, apiKey))
			require.ErrorIs(t, s.CheckCodexOAuthSelected(ctx, c, oauth), errCodexHidden)
		})
	}
}

func TestCodexOAuthBranchAndToolDependencies(t *testing.T) {
	s, key, a := newCodexSessionTest()
	root := []byte(`{"model":"gpt","input":["a"]}`)
	calls := []json.RawMessage{json.RawMessage(`{"type":"function_call","id":"i1","call_id":"c1"}`), json.RawMessage(`{"type":"function_call","id":"i2","call_id":"c2"}`)}
	physical := &openAIWSConn{id: "conn"}
	begin := func(body []byte) *gin.Context {
		c := codexTestRequest(53, "window")
		require.NoError(t, s.BeginCodexOAuthTurn(c.Request.Context(), c, key, key.UserID, body, false))
		currentCodexTurn(c).physical = physical
		return c
	}
	c := begin(root)
	_, err := s.prepareCodexOAuthTurn(c.Request.Context(), c, a, root, "conn")
	require.NoError(t, err)
	require.NoError(t, s.completeCodexOAuthTurn(c.Request.Context(), c, a, "resp_A", "conn", calls))
	delta := []byte(`{"model":"gpt","previous_response_id":"resp_A","input":[{"type":"function_call_output","call_id":"c2"},{"type":"function_call_output","call_id":"c1"}]}`)
	c = begin(delta)
	_, err = s.prepareCodexOAuthTurn(c.Request.Context(), c, a, delta, "conn")
	require.NoError(t, err)
	require.NoError(t, s.completeCodexOAuthTurn(c.Request.Context(), c, a, "resp_B", "conn", nil))
	c = begin(delta)
	_, err = s.prepareCodexOAuthTurn(c.Request.Context(), c, a, delta, "conn")
	require.ErrorIs(t, err, errCodexExpired)
	c = begin(delta)
	_, err = s.prepareCodexOAuthTurn(c.Request.Context(), c, a, delta, "")
	require.ErrorIs(t, err, errCodexExpired)
	full := []byte(`{"model":"gpt","previous_response_id":"resp_A","input":["a",{"type":"function_call","call_id":"c1","id":"i1"},{"type":"function_call","call_id":"c2","id":"i2"},{"type":"function_call_output","call_id":"c1"}]}`)
	c = begin(full)
	elsewhere := &openAIWSConn{id: "elsewhere"}
	currentCodexTurn(c).physical = elsewhere
	prepared, err := s.prepareCodexOAuthTurn(c.Request.Context(), c, a, full, "elsewhere")
	require.NoError(t, err)
	require.False(t, gjson.GetBytes(prepared, "previous_response_id").Exists())
	require.Len(t, gjson.GetBytes(prepared, "input").Array(), 4)
	require.NoError(t, s.completeCodexOAuthTurn(c.Request.Context(), c, a, "resp_C", "elsewhere", nil))
	require.Equal(t, "!", s.cache.(*codexSessionTestCache).state["head:"+currentCodexTurn(c).session])
	ref := []byte(`{"input":[{"type":"item_reference","id":"c1"},{"type":"function_call_output","call_id":"c1"}]}`)
	c = begin(ref)
	currentCodexTurn(c).physical = elsewhere
	_, err = s.prepareCodexOAuthTurn(c.Request.Context(), c, a, ref, "elsewhere")
	require.ErrorIs(t, err, errCodexExpired)
}
func TestCodexOAuthAnonymousSocketAndFallback(t *testing.T) {
	s, key, a := newCodexSessionTest()
	root := []byte(`{"input":["a"]}`)
	child := []byte(`{"previous_response_id":"resp_A","input":["b"]}`)
	c := codexTestRequest(0, "spoofed")
	ctx := c.Request.Context()
	require.NoError(t, s.BeginCodexOAuthTurn(ctx, c, key, key.UserID, root, true))
	currentCodexTurn(c).physical = &openAIWSConn{id: "conn"}
	_, err := s.prepareCodexOAuthTurn(ctx, c, a, root, "conn")
	require.NoError(t, err)
	require.NoError(t, s.completeCodexOAuthTurn(ctx, c, a, "resp_A", "conn", nil))
	require.NoError(t, s.markCodexOAuthHTTPFallback(ctx, c, a))
	require.NoError(t, s.BeginCodexOAuthTurn(ctx, c, key, key.UserID, child, true))
	ok, err := s.codexOAuthHTTPFallback(ctx, c, a)
	require.NoError(t, err)
	require.True(t, ok)
	other := codexTestRequest(0, "spoofed")
	require.NoError(t, s.BeginCodexOAuthTurn(ctx, other, key, key.UserID, child, true))
	require.False(t, CodexOAuthParentAuthorized(other))
	require.ErrorIs(t, s.CheckCodexOAuthSelected(ctx, other, a), errCodexHidden)
	require.Empty(t, s.cache.(*codexSessionTestCache).state)
}

func TestCodexOAuthMixedVersionAndDirectKeyRotation(t *testing.T) {
	s, key, a := newCodexSessionTest()
	key.ID, key.UserID = 15, 7
	c := codexTestRequest(0, "thread")
	c.Set("api_key", key)
	root := []byte(`{"input":["a"]}`)
	require.NoError(t, s.BeginCodexOAuthTurn(c.Request.Context(), c, key, key.UserID, root, false))
	_, err := s.prepareCodexOAuthTurn(c.Request.Context(), c, a, root, "")
	require.NoError(t, err)
	require.NoError(t, s.completeCodexOAuthTurn(c.Request.Context(), c, a, "resp_A", "", nil))
	s.bindHTTPResponseAccount(c.Request.Context(), c, a, "resp_A")
	legacy := NewOpenAIWSStateStore(s.cache)
	_, _, found, err := legacy.GetHTTPResponseOwner(c.Request.Context(), *key.GroupID, "resp_A")
	require.NoError(t, err)
	require.False(t, found)
	rawAcct, err := legacy.GetResponseAccount(c.Request.Context(), *key.GroupID, "resp_A")
	require.NoError(t, err)
	require.Zero(t, rawAcct)
	child := []byte(`{"previous_response_id":"resp_A","input":["b"]}`)
	key.ID++
	c = codexTestRequest(0, "thread")
	require.NoError(t, s.BeginCodexOAuthTurn(c.Request.Context(), c, key, key.UserID, child, false))
	acct, err := legacy.GetResponseAccount(c.Request.Context(), *key.GroupID, CodexOAuthRoutingParent(c, "resp_A"))
	require.NoError(t, err)
	require.Equal(t, a.ID, acct)
	for _, tc := range []struct {
		setting codexOAuthSetting
		want    error
	}{{codexOAuthOff, errCodexExpired}, {codexOAuthUnavailable, errCodexState}} {
		ctx := context.WithValue(c.Request.Context(), codexOAuthSettingKey{}, tc.setting)
		require.ErrorIs(t, s.BeginCodexOAuthTurn(ctx, c, key, key.UserID, child, false), tc.want)
	}
	// An unclassified account cannot inherit an old HTTP owner across users on a shared key.
	key.GroupID = new(int64)
	ctx := context.WithValue(c.Request.Context(), codexOAuthSettingKey{}, codexOAuthOff)
	require.NoError(t, s.BeginCodexOAuthTurn(ctx, c, key, key.UserID, child, false))
	require.ErrorIs(t, s.CheckCodexOAuthSelected(ctx, c, a), errCodexHidden)
}

func TestCodexOAuthImplicitPrefixAndChangedOptions(t *testing.T) {
	for _, tc := range []struct {
		name, opts              string
		incomplete, expectDelta bool
	}{
		{"same_options", `"client_metadata":{"trace":"new"}`, false, true},
		{"changed_instructions", `"instructions":"changed"`, false, false},
		{"incomplete_output", `"client_metadata":{"trace":"new"}`, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, key, a := newCodexSessionTest()
			c := codexTestRequest(53, "window")
			physical := &openAIWSConn{id: "conn"}
			root := []byte(`{"model":"gpt","generate":false,"input":["one"],"client_metadata":{"trace":"old"}}`)
			require.NoError(t, s.BeginCodexOAuthTurn(c.Request.Context(), c, key, key.UserID, root, false))
			currentCodexTurn(c).physical = physical
			_, err := s.prepareCodexOAuthTurn(c.Request.Context(), c, a, root, "conn")
			require.NoError(t, err)
			if tc.incomplete {
				markCodexOAuthHistoryIncomplete(c)
			}
			require.NoError(t, s.completeCodexOAuthTurn(c.Request.Context(), c, a, "resp_A", "conn", []json.RawMessage{json.RawMessage(`"two"`)}))
			next := []byte(`{"model":"gpt","input":["one","two"],` + tc.opts + `}`)
			require.NoError(t, s.BeginCodexOAuthTurn(c.Request.Context(), c, key, key.UserID, next, false))
			currentCodexTurn(c).physical = physical
			body, err := s.prepareCodexOAuthTurn(c.Request.Context(), c, a, next, "conn")
			require.NoError(t, err)
			require.Equal(t, tc.expectDelta, gjson.GetBytes(body, "previous_response_id").Exists())
			if tc.expectDelta {
				require.Empty(t, gjson.GetBytes(body, "input").Array())
			} else {
				require.Len(t, gjson.GetBytes(body, "input").Array(), 2)
			}
		})
	}
}

func BenchmarkCodexOAuthHistoryDigest(b *testing.B) {
	for _, tc := range []struct {
		name    string
		size, n int
	}{{"typical", 256, 32}, {"tool_1MiB", 1 << 20, 1}} {
		b.Run(tc.name, func(b *testing.B) {
			call := json.RawMessage(`{"type":"function_call","call_id":"c","arguments":"{}"}`)
			out, _ := json.Marshal(map[string]string{"type": "function_call_output", "call_id": "c", "output": strings.Repeat("x", tc.size)})
			items := make([]json.RawMessage, 0, 2*tc.n)
			for i := 0; i < tc.n; i++ {
				items = append(items, call, out)
			}
			b.SetBytes(int64(tc.n * (len(call) + len(out))))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var history codexPrefix
				if err := history.appendItems(items, false); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestCodexOAuthUnavailableStateStandaloneDelivery(t *testing.T) {
	s, key, account := newCodexSessionTest()
	cache := s.cache.(*codexSessionTestCache)
	cache.readErr = errors.New("redis unavailable")
	body := []byte(`{"input":["independent"]}`)
	c := codexTestRequest(53, "")
	ctx := c.Request.Context()
	require.NoError(t, s.BeginCodexOAuthTurn(ctx, c, key, key.UserID, body, false))
	fallback, err := s.codexOAuthHTTPFallback(ctx, c, account)
	require.NoError(t, err)
	require.False(t, fallback)
	_, err = s.prepareCodexOAuthTurn(ctx, c, account, body, "")
	require.NoError(t, err)
	require.NoError(t, s.completeCodexOAuthTurn(ctx, c, account, "resp_A", "", nil))
	require.Empty(t, cache.state)
	c = codexTestRequest(53, "known-thread")
	require.NoError(t, s.BeginCodexOAuthTurn(ctx, c, key, key.UserID, body, false))
	_, err = s.codexOAuthHTTPFallback(ctx, c, account)
	require.ErrorIs(t, err, errCodexState)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	cache.readErr = context.Canceled
	_, err = s.codexOAuthHTTPFallback(canceled, c, account)
	require.ErrorIs(t, err, context.Canceled)
	settingsUnavailable := context.WithValue(ctx, codexOAuthSettingKey{}, codexOAuthUnavailable)
	require.NoError(t, s.BeginCodexOAuthTurn(settingsUnavailable, c, key, key.UserID, body, false))
	require.NoError(t, s.CheckCodexOAuthSelected(settingsUnavailable, c, account))
	require.False(t, s.CodexOAuthUpstreamEligible(settingsUnavailable, account))
}

func TestCodexOAuthOutputItemPrefixMetadata(t *testing.T) {
	const doneType = "response.output_item.done"
	const baseItem = `"type":"message","id":"msg_previous","role":"assistant","content":[{"type":"output_text","text":"old answer"}]`
	const cosmetic = `"internal_chat_message_metadata_passthrough":{"turn_id":"turn-1","create_time":123.5,"content_token_count":8}`
	const observedCall = `"internal_chat_message_metadata_passthrough":{"executed_tool_calls":[{"name":"read","arguments":{"path":"file"},"tool_result_metadata":{"status":"changed"}}]}`
	cases := []struct {
		name, output, replay, rawReplay string
		delta                           bool
	}{
		{name: "upstream internal metadata omitted by client", output: baseItem + "," + cosmetic, replay: baseItem, delta: true},
		{name: "upstream recorded tool metadata missing from replay", output: baseItem + "," + observedCall, replay: baseItem},
		{name: "raw replay tool metadata stripped by request transform", output: baseItem + "," + cosmetic, replay: baseItem, rawReplay: baseItem + "," + observedCall},
		{name: "upstream answer changed", output: baseItem + "," + cosmetic, replay: strings.Replace(baseItem, "old answer", "edited answer", 1)},
		{name: "referenced identity changed", output: baseItem + "," + cosmetic, replay: strings.Replace(baseItem, "msg_previous", "msg_another", 1)},
		{name: "ordinary metadata remains significant", output: baseItem + `,"metadata":{"label":"keep"}`, replay: baseItem},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, key, a := newCodexSessionTest()
			c := codexTestRequest(53, "window")
			ctx := c.Request.Context()
			physical := &openAIWSConn{id: "conn"}
			first := []byte(`{"model":"gpt","input":["question"]}`)
			require.NoError(t, s.BeginCodexOAuthTurn(ctx, c, key, key.UserID, first, false))
			currentCodexTurn(c).physical = physical
			_, err := s.prepareCodexOAuthTurn(ctx, c, a, first, "conn")
			require.NoError(t, err)
			var observed codexOAuthOutput
			defer observed.close()
			frame := []byte(`{"type":"response.output_item.done","output_index":0,"item":{` + tc.output + `}}`)
			require.NoError(t, observed.observe(frame, doneType))
			require.Len(t, observed.done, 1)
			require.NoError(t, s.completeCodexOAuthTurn(ctx, c, a, "resp_A", "conn", observed.done))

			followup := func(item string) []byte {
				return []byte(`{"model":"gpt","input":["question",{` + item + `},"followup"]}`)
			}
			rawReplay := tc.rawReplay
			if rawReplay == "" {
				rawReplay = tc.replay
			}
			require.NoError(t, s.BeginCodexOAuthTurn(ctx, c, key, key.UserID, followup(rawReplay), false))
			currentCodexTurn(c).physical = physical
			actual, err := s.prepareCodexOAuthTurn(ctx, c, a, followup(tc.replay), "conn")
			require.NoError(t, err)
			if tc.delta {
				require.Equal(t, "resp_A", gjson.GetBytes(actual, "previous_response_id").String())
				require.JSONEq(t, `["followup"]`, gjson.GetBytes(actual, "input").Raw)
			} else {
				require.False(t, gjson.GetBytes(actual, "previous_response_id").Exists())
				require.Len(t, gjson.GetBytes(actual, "input").Array(), 3)
			}
		})
	}
}

func TestCodexOAuthUnsignedSharedAPIKeyRetainsLegacyOwner(t *testing.T) {
	s, key, _ := newCodexSessionTest()
	c := codexTestRequest(0, "window")
	ctx := c.Request.Context()
	c.Set("api_key", key)
	SetOpenAIHTTPResponseOwner(c, key.UserID, key.ID)
	require.NoError(t, s.BeginCodexOAuthTurn(ctx, c, key, key.UserID, []byte(`{"input":"first"}`), false))
	account := &Account{ID: 31, Platform: PlatformOpenAI, Type: AccountTypeAPIKey}
	s.bindHTTPResponseAccount(ctx, c, account, "resp_unsigned")
	owned, err := s.ValidateOpenAIHTTPResponseOwner(ctx, *key.GroupID, "resp_unsigned", key.UserID, key.ID)
	require.NoError(t, err)
	require.True(t, owned)
	require.Empty(t, s.cache.(*codexSessionTestCache).state)
}
