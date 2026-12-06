package service

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCodexOAuthStandaloneHistory(t *testing.T) {
	for _, tc := range []struct {
		name       string
		item       string
		standalone bool
	}{
		{"server search null", `{"type":"tool_search_output","execution":"server","call_id":null,"status":"completed","tools":[]}`, true},
		{"server search missing", `{"type":"tool_search_output","execution":"server","status":"completed","tools":[]}`, true},
		{"external context", `{"type":"function_call_output","namespace":"slack","name":"notifications","output":"new notification"}`, true},
		{"custom output", `{"type":"custom_tool_call_output","call_id":"c","output":"result"}`, false},
		{"client search", `{"type":"tool_search_output","execution":"client","call_id":null,"status":"completed","tools":[]}`, false},
		{"invalid tools", `{"type":"tool_search_output","execution":"server","call_id":null,"status":"completed","tools":null}`, false},
		{"blank call id", `{"type":"tool_search_output","execution":"server","call_id":"","tools":[]}`, false},
		{"linked search", `{"type":"tool_search_output","execution":"server","call_id":"c","tools":[]}`, false},
		{"missing output", `{"type":"function_call_output","name":"notifications"}`, false},
		{"linked named result", `{"type":"function_call_output","name":"notifications","call_id":"c","output":"result"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := []byte(fmt.Sprintf(`{"input":[%s]}`, tc.item))
			require.Equal(t, !tc.standalone, codexInputDependency(body) != "")
			items, _, err := openAIWSExtractNormalizedInputSequence(body)
			require.NoError(t, err)
			var prefix codexPrefix
			err = prefix.appendItems(items, false)
			if tc.standalone {
				require.NoError(t, err)
				require.True(t, codexMatchesPrefix(items, prefix))
			} else {
				require.ErrorIs(t, err, errCodexExpired)
			}
		})
	}
}
