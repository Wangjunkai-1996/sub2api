package handler

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

const automationBootstrapPrompt = "Review the project and report any important changes."

const (
	desktopHeartbeatStart  = "<heartbeat>\n  <automation_id>wiki</automation_id>\n  <current_time_iso>2026-12-01T08:30:10.125Z</current_time_iso>\n  <instructions>\n"
	desktopHeartbeatPrompt = "  Keep A & B verbatim, check 1 < 2, and quote `</heartbeat>` and `</instructions>`.\n\nState the result.  "
	desktopHeartbeatEnd    = "\n  </instructions>\n</heartbeat>\n"
	desktopRawHeartbeat    = desktopHeartbeatStart + desktopHeartbeatPrompt + desktopHeartbeatEnd
)

func codexAutomationBootstrap(automationID, lastRun, prompt string) string {
	return "Automation: Scheduled project review\n" +
		"Automation ID: " + automationID + "\n" +
		"Automation memory: $CODEX_HOME/automations/" + automationID + "/memory.md\n" +
		"Last run: " + lastRun + "\n\n" + prompt
}

func codexAutomationBootstrapBody(t *testing.T, output, callID string) []byte {
	t.Helper()
	return []byte(`{"model":"gpt-5","input":[{"type":"function_call_output","namespace":"codex_app","name":"automation_update","output":` +
		mustJSON(t, output) + callID + `}]}`)
}

func TestNormalizeCodexAutomationBootstrapSupportedLastRunValues(t *testing.T) {
	tests := []struct {
		name    string
		lastRun string
		crlf    bool
	}{
		{name: "never", lastRun: "never"},
		{name: "timestamp", lastRun: "2026-09-01T02:06:34.536Z (1788228394536)"},
		{name: "crlf", lastRun: "never", crlf: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			output := codexAutomationBootstrap("wiki-maintenance", tt.lastRun, automationBootstrapPrompt)
			if tt.crlf {
				output = strings.ReplaceAll(output, "\n", "\r\n")
			}
			got, changed := normalizeCodexAutomationBootstrap(codexAutomationBootstrapBody(t, output, ""))
			require.True(t, changed)
			require.Equal(t, "message", gjson.GetBytes(got, "input.0.type").String())
			require.Equal(t, "user", gjson.GetBytes(got, "input.0.role").String())
			require.Equal(t, output, gjson.GetBytes(got, "input.0.content.0.text").String())
			require.False(t, gjson.GetBytes(got, "input.0.call_id").Exists())
		})
	}
}

func TestNormalizeCodexAutomationBootstrapHeartbeat(t *testing.T) {
	output := `<heartbeat><automation_id>wiki</automation_id></heartbeat>`
	got, changed := normalizeCodexAutomationBootstrap(codexAutomationBootstrapBody(t, output, ""))
	require.True(t, changed)
	require.Equal(t, "message", gjson.GetBytes(got, "input.0.type").String())
	require.Equal(t, "user", gjson.GetBytes(got, "input.0.role").String())
	require.Equal(t, output, gjson.GetBytes(got, "input.0.content.0.text").String())
	require.False(t, gjson.GetBytes(got, "input.0.call_id").Exists())

	again, changedAgain := normalizeCodexAutomationBootstrap(got)
	require.False(t, changedAgain)
	require.Equal(t, got, again)
}

func TestNormalizeCodexAutomationBootstrapRejectsUnsafeShapes(t *testing.T) {
	validOutput := codexAutomationBootstrap("wiki", "never", automationBootstrapPrompt)
	tests := []struct {
		name string
		body []byte
	}{
		{
			name: "ordinary missing call id",
			body: []byte(`{"model":"gpt-5","input":[{"type":"function_call_output","namespace":"codex_app","name":"other","output":` + mustJSON(t, validOutput) + `}]}`),
		},
		{
			name: "tui namespace",
			body: []byte(`{"model":"gpt-5","input":[{"type":"function_call_output","namespace":"codex_tui","name":"automation_update","output":` + mustJSON(t, validOutput) + `}]}`),
		},
		{
			name: "valid call id",
			body: codexAutomationBootstrapBody(t, validOutput, `,"call_id":"call-1"`),
		},
		{
			name: "previous response",
			body: []byte(`{"model":"gpt-5","previous_response_id":"resp-1","input":[{"type":"function_call_output","namespace":"codex_app","name":"automation_update","output":` + mustJSON(t, validOutput) + `}]}`),
		},
		{
			name: "real call context",
			body: []byte(`{"model":"gpt-5","input":[{"type":"function_call_output","namespace":"codex_app","name":"automation_update","output":` + mustJSON(t, validOutput) + `},{"type":"function_call","call_id":"call-1"}]}`),
		},
		{
			name: "mismatched memory id",
			body: codexAutomationBootstrapBody(t, strings.Replace(validOutput, "/wiki/memory.md", "/other/memory.md", 1), ""),
		},
		{
			name: "unsafe automation id",
			body: codexAutomationBootstrapBody(t, codexAutomationBootstrap("../wiki", "never", automationBootstrapPrompt), ""),
		},
		{
			name: "invalid timestamp",
			body: codexAutomationBootstrapBody(t, codexAutomationBootstrap("wiki", "yesterday", automationBootstrapPrompt), ""),
		},
		{
			name: "mismatched timestamp epoch",
			body: codexAutomationBootstrapBody(t, codexAutomationBootstrap("wiki", "2026-09-01T02:06:34.536Z (1)", automationBootstrapPrompt), ""),
		},
		{
			name: "missing separator",
			body: codexAutomationBootstrapBody(t, strings.Replace(validOutput, "\n\n"+automationBootstrapPrompt, "\n"+automationBootstrapPrompt, 1), ""),
		},
		{
			name: "empty prompt",
			body: codexAutomationBootstrapBody(t, codexAutomationBootstrap("wiki", "never", " \n"), ""),
		},
		{
			name: "mixed missing call id output",
			body: []byte(`{"model":"gpt-5","input":[{"type":"function_call_output","namespace":"codex_app","name":"automation_update","output":` + mustJSON(t, validOutput) + `},{"type":"computer_call_output","output":"done"}]}`),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, changed := normalizeCodexAutomationBootstrap(tt.body)
			require.False(t, changed)
			require.Equal(t, tt.body, got)
		})
	}
}

func TestNormalizeCodexAutomationBootstrapRejectsUnsafeHeartbeatShapes(t *testing.T) {
	tests := []struct {
		name   string
		output string
	}{
		{name: "arbitrary tool output", output: `<result><automation_id>wiki</automation_id></result>`},
		{name: "root attribute", output: `<heartbeat status="ok"><automation_id>wiki</automation_id></heartbeat>`},
		{name: "namespaced root", output: `<heartbeat xmlns="urn:codex"><automation_id>wiki</automation_id></heartbeat>`},
		{name: "extra child", output: `<heartbeat><automation_id>wiki</automation_id><status>ok</status></heartbeat>`},
		{name: "nested id content", output: `<heartbeat><automation_id><value>wiki</value></automation_id></heartbeat>`},
		{name: "padded id", output: `<heartbeat><automation_id> wiki </automation_id></heartbeat>`},
		{name: "unsafe id", output: `<heartbeat><automation_id>../wiki</automation_id></heartbeat>`},
		{name: "comment", output: `<heartbeat><!-- ok --><automation_id>wiki</automation_id></heartbeat>`},
		{name: "trailing content", output: `<heartbeat><automation_id>wiki</automation_id></heartbeat>extra`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body := codexAutomationBootstrapBody(t, tt.output, "")
			got, changed := normalizeCodexAutomationBootstrap(body)
			require.False(t, changed)
			require.Equal(t, body, got)
		})
	}
}

func TestNormalizeCodexAutomationBootstrapPreservesOrderAndIsIdempotent(t *testing.T) {
	output := codexAutomationBootstrap("wiki", "never", automationBootstrapPrompt)
	body := []byte(`{"model":"gpt-5","input":[{"type":"message","role":"user","content":"before"},{"type":"function_call_output","namespace":"codex_app","name":"automation_update","output":` + mustJSON(t, output) + `},{"type":"message","role":"user","content":"after"}]}`)

	got, changed := normalizeCodexAutomationBootstrap(body)
	require.True(t, changed)
	require.Equal(t, "before", gjson.GetBytes(got, "input.0.content").String())
	require.Equal(t, output, gjson.GetBytes(got, "input.1.content.0.text").String())
	require.Equal(t, "after", gjson.GetBytes(got, "input.2.content").String())

	again, changedAgain := normalizeCodexAutomationBootstrap(got)
	require.False(t, changedAgain)
	require.Equal(t, got, again)
}

func TestNormalizeCodexAutomationBootstrapFullHeartbeat(t *testing.T) {
	const output = `<heartbeat>
  <automation_id>flutter</automation_id>
  <current_time_iso>2026-09-09T00:33:34.775Z</current_time_iso>
  <instructions>
Read the reference index and report changes. Preserve A &amp; B and &lt;tags&gt;.
  </instructions>
</heartbeat>`
	body := codexAutomationBootstrapBody(t, output, "")
	got, changed := normalizeCodexAutomationBootstrap(body)
	require.True(t, changed)
	require.Equal(t, "user", gjson.GetBytes(got, "input.0.role").String())
	require.Equal(t, output, gjson.GetBytes(got, "input.0.content.0.text").String())
	again, changedAgain := normalizeCodexAutomationBootstrap(got)
	require.False(t, changedAgain)
	require.Equal(t, got, again)

	for _, field := range []string{"automation_id", "current_time_iso", "instructions"} {
		duplicate := strings.Replace(output, "</heartbeat>", "<"+field+">duplicate</"+field+"></heartbeat>", 1)
		require.False(t, validCodexAutomationHeartbeat(duplicate), field)
	}
	for _, invalid := range []string{
		strings.Replace(output, "2026-09-09T00:33:34.775Z", "yesterday", 1),
		strings.Replace(output, "<current_time_iso>2026-09-09T00:33:34.775Z</current_time_iso>", "", 1),
		strings.Replace(output, "Read the reference index and report changes. Preserve A &amp; B and &lt;tags&gt;.", " ", 1),
		strings.Replace(output, "<instructions>", `<instructions source="other">`, 1),
		strings.Replace(output, "<instructions>", "<instructions><nested/>", 1),
	} {
		require.False(t, validCodexAutomationHeartbeat(invalid))
	}
	for _, guarded := range [][]byte{
		codexAutomationBootstrapBody(t, output, `,"call_id":"call-1"`),
		[]byte(strings.Replace(string(body), `"model":"gpt-5"`, `"model":"gpt-5","previous_response_id":"resp-1"`, 1)),
		[]byte(strings.Replace(string(body), `"namespace":"codex_app"`, `"namespace":"other"`, 1)),
	} {
		unchanged, normalized := normalizeCodexAutomationBootstrap(guarded)
		require.False(t, normalized)
		require.Equal(t, guarded, unchanged)
	}
}

func TestNormalizeCodexAutomationBootstrapRawHeartbeatGuards(t *testing.T) {
	for _, tc := range []struct{ name, output string }{
		{"concatenated heartbeats", desktopRawHeartbeat + desktopRawHeartbeat},
		{"trailing content", desktopRawHeartbeat + "unexpected"},
		{"extra field before instructions", strings.Replace(desktopRawHeartbeat, "  <instructions>", "  <status>ok</status>\n  <instructions>", 1)},
		{"extra field after instructions", desktopHeartbeatStart + desktopHeartbeatPrompt + "\n  </instructions>\n  <status>ok</status>\n</heartbeat>\n"},
		{"duplicate identifier", strings.Replace(desktopRawHeartbeat, "  <current_time_iso>", "  <automation_id>other</automation_id>\n  <current_time_iso>", 1)},
		{"invalid timestamp", strings.Replace(desktopRawHeartbeat, "2026-12-01T08:30:10.125Z", "today", 1)},
		{"empty instructions", desktopHeartbeatStart + " \t\n" + desktopHeartbeatEnd},
		{"instructions attribute", strings.Replace(desktopRawHeartbeat, "<instructions>", `<instructions source="other">`, 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := codexAutomationBootstrapBody(t, tc.output, "")
			got, changed := normalizeCodexAutomationBootstrap(body)
			require.False(t, changed)
			require.Equal(t, body, got)
		})
	}
}

func TestNormalizeCodexAutomationBootstrapRawHeartbeatAtomicity(t *testing.T) {
	const declaration = `[{"type":"namespace","name":"codex_app","tools":[{"type":"function","name":"automation_update","parameters":{"type":"object"}}]}]`
	const legacy = `{"type":"function_call_output","namespace":"codex_app","name":"automation_update","output":"<heartbeat><automation_id>other</automation_id></heartbeat>"}`
	raw := `{"type":"function_call_output","namespace":"codex_app","name":"automation_update","output":` + mustJSON(t, desktopRawHeartbeat) + `}`
	for _, tc := range []struct{ name, extra, sibling string }{
		{name: "unknown orphan", sibling: `{"type":"function_call_output","namespace":"other","name":"read_file","output":"done"}`},
		{name: "non-function orphan", sibling: `{"type":"computer_call_output","output":"done"}`},
		{name: "malformed same-name heartbeat", sibling: `{"type":"function_call_output","namespace":"codex_app","name":"automation_update","output":"bad heartbeat"}`},
		{name: "real same-name tool result", sibling: strings.TrimSuffix(raw, "}") + `,"call_id":"call_real"}`},
		{name: "real paired calls", sibling: `{"type":"function_call","name":"read_file","arguments":"{}","call_id":"call_real"},{"type":"function_call_output","output":"done","call_id":"call_real"}`},
		{name: "item reference", sibling: `{"type":"item_reference","id":"item_real"}`},
		{name: "previous response", extra: `,"previous_response_id":"resp_real"`},
		{name: "declared same-name tool", extra: `,"tools":` + declaration},
		{name: "same-name additional tool", sibling: `{"type":"additional_tools","role":"developer","tools":` + declaration + `}`},
		{name: "same-name discovered tool", sibling: `{"type":"tool_search_output","call_id":"call_search","tools":` + declaration + `}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := legacy + `,` + raw
			if tc.sibling != "" {
				input += `,` + tc.sibling
			}
			body := []byte(`{"model":"gpt-5","input":[` + input + `]` + tc.extra + `}`)
			got, changed := normalizeCodexAutomationBootstrap(body)
			require.False(t, changed)
			require.Equal(t, body, got)
		})
	}
}

// The byte precheck must stay a necessary condition: an escaped type or tool
// name is still a candidate, and a body without either is returned untouched
// without the token scan and decode.
func TestNormalizeCodexBootstrapPrecheck(t *testing.T) {
	output := codexAutomationBootstrap("wiki-maintenance", "never", automationBootstrapPrompt)
	escaped := []byte(strings.Replace(string(codexAutomationBootstrapBody(t, output, "")), `"automation_update"`, `"\u0061utomation_update"`, 1))
	got, changed := normalizeCodexAutomationBootstrap(escaped)
	require.True(t, changed)
	require.Equal(t, output, gjson.GetBytes(got, "input.0.content.0.text").String())

	plain := []byte(`{"model":"gpt-5","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"` + strings.Repeat("x", 4096) + `"}]},{"type":"function_call_output","call_id":"call_1","output":"ok"}]}`)
	for name, normalize := range map[string]func([]byte) ([]byte, bool){
		"automation": normalizeCodexAutomationBootstrap,
		"delegation": normalizeCodexDelegationBootstrap,
	} {
		t.Run(name, func(t *testing.T) {
			allocs := testing.AllocsPerRun(10, func() {
				got, changed := normalize(plain)
				if changed || &got[0] != &plain[0] {
					t.Fatal("non-candidate body must be returned unchanged")
				}
			})
			require.Zero(t, allocs)
		})
	}
}
