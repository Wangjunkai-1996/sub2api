package wsttft

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestWSTTFTOutputKinds(t *testing.T) {
	for _, tc := range []struct {
		event, payload string
		output         bool
	}{
		{"response.created", `{"response":{"id":"r"}}`, false},
		{"response.in_progress", `{"delta":"not output"}`, false},
		{"codex.rate_limits", `{"remaining":12}`, false},
		{"keepalive", `{"delta":"ping"}`, false},
		{"response.output_item.added", `{"item":{"type":"function_call","name":"f","arguments":""}}`, false},
		{"response.output_item.done", `{"item":{"type":"reasoning","encrypted_content":"x","summary":[]}}`, false},
		{"response.output_text.delta", `{"delta":""}`, false},
		{"response.output_text.delta", `{"delta":{"bad":1}}`, false},
		{"response.output_text.delta", `{"delta":false}`, false},
		{"response.function_call_arguments.delta", `{"delta":"{"}`, true},
		{"response.reasoning_summary_text.delta", `{"delta":"思考"}`, true},
		{"response.output_text.delta", `{"delta":"答"}`, true},
		{"response.refusal.done", `{"refusal":"No"}`, true},
		{"response.custom_tool_call_input.done", `{"input":"test"}`, true},
		{"response.output_item.added", `{"item":{"arguments":"{}"}}`, true},
		{"response.output_item.done", `{"item":{"content":[{"text":"full"}]}}`, true},
		{"response.reasoning_summary_part.added", `{"part":{"type":"summary_text","text":"note"}}`, true},
		{"response.content_part.added", `{"part":{"text":""}}`, false},
		{"response.output_text.done", `{"text":"complete"}`, true},
		{"response.failed", `{"error":{"message":"failed"}}`, false},
		{"response.completed", `{"response":{"usage":{"output_tokens":7}}}`, false},
	} {
		assert.Equal(t, tc.output, StartsOutput(tc.event, []byte(tc.payload)), "%s %s", tc.event, tc.payload)
	}
	assert.Equal(t, "_kkai_ttft_ms_3eb1bd439947eb762998e566", Field("0123456789abcdef0123456789abcdef"))
	assert.Empty(t, Field(""))
	assert.EqualValues(t, 1, Millis(time.Microsecond))
	assert.EqualValues(t, 765, Millis(765*time.Millisecond))
}
