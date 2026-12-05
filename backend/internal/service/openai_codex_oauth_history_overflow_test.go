package service

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCodexOAuthHistoryOverflowLocalToolPair(t *testing.T) {
	var history codexPrefix
	var items []json.RawMessage
	for i := 0; i < maxCodexDependencyIDs; i++ {
		items = append(items, json.RawMessage(fmt.Sprintf(`{"type":"message","id":"msg_%d"}`, i)))
	}
	call := json.RawMessage(`{"type":"function_call","call_id":"c","id":"fc_c","arguments":"{}"}`)
	output := json.RawMessage(`{"type":"function_call_output","call_id":"c","output":"ok"}`)
	items = append(items, call, output)
	require.NoError(t, history.appendItems(items, false))
	require.True(t, history.Overflow)
	require.Equal(t, len(items), history.Count)
	require.True(t, codexMatchesPrefix(items, history))
	require.LessOrEqual(t, len(history.Items)+len(history.Calls), maxCodexDependencyIDs)
	require.ErrorIs(t, history.appendItems([]json.RawMessage{output}, true), errCodexExpired)
	require.ErrorIs(t, history.appendItems([]json.RawMessage{call, output, output}, false), errCodexExpired)
	require.NoError(t, history.appendItems([]json.RawMessage{call}, true))
	require.NoError(t, history.appendItems([]json.RawMessage{output}, true))
	require.ErrorIs(t, history.appendItems([]json.RawMessage{output}, true), errCodexExpired)
}
