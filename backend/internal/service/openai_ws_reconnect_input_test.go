package service

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

const (
	wsReconnectLabel       = `"id":"at_019001cc-4599-7aac-b034-eee4cf17f100",`
	wsReconnectFunction    = `{"type":"function","name":"read","description":"read text","parameters":{"type":"object","properties":{"id":{"type":"string"}}},"strict":false}`
	wsReconnectNamespace   = `{"type":"namespace","name":"local","description":"local","tools":[` + wsReconnectFunction + `,{"type":"custom","name":"patch","description":"edit","format":{"type":"grammar","syntax":"lark","definition":"start: TEXT"}}]}`
	wsReconnectDeclaration = `{"type":"additional_tools",` + wsReconnectLabel + `"role":"developer","tools":[` + wsReconnectNamespace + `]}`
)

func TestWSReconnectToolDeclarations(t *testing.T) {
	const marker = `"input":[`
	frame := func(decl string) []byte {
		return []byte(strings.Replace(wsResumeFull, marker, marker+decl+",", 1))
	}
	original := frame(wsReconnectDeclaration)
	plain := frame(strings.Replace(wsReconnectDeclaration, wsReconnectLabel, "", 1))
	require.True(t, openAIWSIndependentFrame(original, "", ""))
	require.True(t, openAIWSIndependentFrame(plain, "", ""))
	require.Equal(t, plain, stripOpenAIWSReconnectItemIDs(original))
	require.Equal(t, frame(wsReconnectDeclaration), original)
	for _, tc := range []struct{ name, before, after string }{
		{"foreign", "at_", "rs_"},
		{"non UUID", wsReconnectLabel, `"id":"at_local",`},
		{"duplicate label", wsReconnectLabel, wsReconnectLabel + wsReconnectLabel},
		{"role", "developer", "user"},
		{"spurious output", wsReconnectLabel, `"call_id":"call_1",`},
		{"empty", wsReconnectNamespace, ""},
		{"unresolved namespace", wsReconnectNamespace, `{"name":"local","type":"namespace"}`},
		{"duplicate namespace", wsReconnectNamespace, wsReconnectNamespace + "," + wsReconnectNamespace},
		{"duplicate name", `"patch"`, `"read"`},
		{"duplicate key", `"read"`, `"read","name":"again"`},
		{"duplicate schema key", `"properties"`, `"properties":{},"properties"`},
		{"external schema", `"properties"`, `"$ref":"https://example.invalid/schema","properties"`},
		{"remote resource", `"strict":false`, `"file_id":"resource"`},
		{"hosted tool", wsReconnectFunction, `{"type":"web_search","name":"web"}`},
		{"private reasoning", wsReconnectLabel, `"encrypted_content":"opaque",`},
		{"nested reference", `"syntax":"lark"`, `"syntax":"lark","id":"foreign"`},
		{"unsupported nested type", `"grammar"`, `"remote"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.False(t, openAIWSIndependentFrame(frame(strings.Replace(wsReconnectDeclaration, tc.before, tc.after, 1)), "", ""))
		})
	}
	for _, body := range []string{
		`{"input":[` + wsReconnectDeclaration + `,{"role":"user","content":"continue"}]}`,
		`{"input":[` + wsReconnectDeclaration + `,{"type":"function_call_output","call_id":"c","output":"done"}]}`,
		strings.Replace(wsResumeFull, marker, `"tools":[`+wsReconnectNamespace+`],`+marker+wsReconnectDeclaration+",", 1),
		strings.Replace(wsResumeFull, `{"role":"user","content":"next"}`, wsReconnectDeclaration+`,{"role":"user","content":"next"}`, 1),
		string(frame(wsReconnectDeclaration + `,{"type":"reasoning","encrypted_content":"opaque"}`)),
	} {
		require.False(t, openAIWSIndependentFrame([]byte(body), "", ""))
	}
}

func TestWSReconnectIndependentFrame(t *testing.T) {
	const (
		question = `{"role":"user","content":[{"type":"input_text","text":"check"}]}`
		answer   = `{"type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"done"}]}`
		labeled  = `{"type":"message","id":"msg_abc-123","role":"assistant","content":"done"}`
		next     = `{"role":"user","content":"继续"}`
		history  = `"input":[` + question + `,` + answer + `,` + next + `]`
		call     = `{"type":"function_call","name":"read","arguments":"{}","call_id":"c"}`
		output   = `{"type":"function_call_output","call_id":"c","output":"done"}`
		custom   = `{"type":"custom_tool_call","name":"patch","input":"patch data","call_id":"d"}`
		result   = `{"type":"custom_tool_call_output","call_id":"d","output":"applied"}`
		warmup   = `{"generate":false,"input":[]}`
		finished = `,` + answer + `,` + next + `]}`
	)
	for _, tc := range []struct {
		name, body, warmupID string
		ok                   bool
	}{
		{"inline transcript", `{` + history + `}`, "", true},
		{"inline message ID", `{"input":[` + question + `,` + labeled + `,` + next + `]}`, "", true},
		{"incomplete message with ID", `{"input":[` + question + `,{"type":"message","id":"msg_partial","role":"assistant","status":"in_progress","content":"partial"},` + next + `]}`, "", false},
		{"message with call ID", `{"input":[` + question + `,{"type":"message","id":"msg_a","role":"assistant","call_id":"c","content":"done"},` + next + `]}`, "", false},
		{"non-object input", `{"input":[` + question + `,` + labeled + `,null,` + next + `]}`, "", false},
		{"message ID without content", `{"input":[` + question + `,{"type":"message","id":"msg_old","role":"assistant"},` + next + `]}`, "", false},
		{"message ID without type", `{"input":[` + question + `,{"id":"msg_old","role":"assistant","content":"done"},` + next + `]}`, "", false},
		{"foreign ID", `{"input":[` + question + `,{"type":"message","id":"resp_old","role":"assistant","content":"done"},` + next + `]}`, "", false},
		{"duplicate ID", `{"input":[` + question + `,{"type":"message","id":"msg_a","id":"msg_b","role":"assistant","content":"done"},` + next + `]}`, "", false},
		{"nested ID", `{"input":[` + question + `,{"type":"message","id":"msg_old","role":"assistant","content":[{"type":"output_text","text":"done","id":"msg_part"}]},` + next + `]}`, "", false},
		{"message outside input", `{` + history + `,"metadata":{"other":` + labeled + `}}`, "", false},
		{"tool ID", `{"input":[` + question + `,{"type":"function_call","id":"msg_old","call_id":"c","name":"read","arguments":"{}"},` + output + finished, "", false},
		{"prewarm with developer message", `{"generate":false,"input":[{"type":"message","role":"developer","id":"msg_dev","content":"instructions"}]}`, "", false},
		{"string only", `{"input":"new task"}`, "", false},
		{"continue only", `{"input":[` + next + `]}`, "", false},
		{"no reply", `{"input":[` + question + `,` + next + `]}`, "", false},
		{"no current input", `{"input":[` + question + `,` + answer + `]}`, "", false},
		{"assistant first", `{"input":[` + answer + `,` + question + `,` + next + `]}`, "", false},
		{"empty user", `{"input":[` + question + `,` + answer + `,{"role":"user","content":" "}]}`, "", false},
		{"empty input", `{"input":[]}`, "", false},
		{"old response", `{"previous_response_id":"resp_A",` + history + `}`, "", false},
		{"warmup", warmup, "", true},
		{"warmup without input", `{"generate":false}`, "", true},
		{"warmup with history", `{"generate":false,` + history + `}`, "", false},
		{"warmup with output", `{"generate":false,"input":[` + output + `]}`, "", false},
		{"repeat warmup", warmup, "resp_warm", false},
		{"same warmup", `{"previous_response_id":"resp_warm",` + history + `}`, "resp_warm", true},
		{"unlinked after warmup", `{` + history + `}`, "resp_warm", true},
		{"wrong warmup", `{"previous_response_id":"resp_A",` + history + `}`, "resp_warm", false},
		{"delta after warmup", `{"previous_response_id":"resp_warm","input":[` + next + `]}`, "resp_warm", false},
		{"tool result is current", `{"input":[` + question + `,` + call + `,` + output + `]}`, "", false},
		{"new user before final answer", `{"input":[` + question + `,` + call + `,` + output + `,` + next + `]}`, "", false},
		{"pre-tool answer is not final", `{"input":[` + question + `,` + answer + `,` + call + `,` + output + `,` + next + `]}`, "", false},
		{"commentary after tool", `{"input":[` + question + `,` + call + `,` + output + `,{"role":"assistant","phase":"commentary","content":"working"},` + next + `]}`, "", false},
		{"tool history then user", `{"input":[` + question + `,` + custom + `,` + result + finished, "", true},
		{"parallel tools", `{"input":[` + question + `,` + call + `,` + custom + `,` + result + `,` + output + finished, "", true},
		{"foreign tool output id", `{"input":[` + question + `,` + call + `,{"type":"function_call_output","id":"msg_x","call_id":"c","output":"ok"}` + finished, "", false},
		{"nested reference in output", `{"input":[` + question + `,` + call + `,{"type":"function_call_output","id":"fco_1","call_id":"c","output":[{"type":"input_text","text":"ok","file_id":"file_x"}]}` + finished, "", false},
		{"duplicate output ID", `{"input":[` + question + `,` + call + `,{"type":"function_call_output","id":"fco_1","id":"fco_2","call_id":"c","output":"ok"}` + finished, "", false},
		{"tool without user", `{"input":[` + call + `,` + output + finished, "", false},
		{"orphan", `{"input":[` + question + `,` + output + finished, "", false},
		{"unresolved", `{"input":[` + question + `,` + call + `,` + custom + `,` + result + finished, "", false},
		{"result crosses user turn", `{"input":[` + question + `,` + call + `,` + next + `,` + output + finished, "", false},
		{"reversed", `{"input":[` + question + `,` + output + `,` + call + finished, "", false},
		{"duplicate call", `{"input":[` + question + `,` + call + `,` + output + `,` + call + `,` + output + finished, "", false},
		{"duplicate output", `{"input":[` + question + `,` + call + `,` + output + `,` + output + finished, "", false},
		{"wrong result type", `{"input":[` + question + `,` + call + `,{"type":"custom_tool_call_output","call_id":"c","output":"ok"}` + finished, "", false},
		{"unfinished tool", `{"input":[` + question + `,{"type":"function_call","status":"in_progress","call_id":"c","name":"read","arguments":"{}"},` + output + finished, "", false},
		{"encrypted", `{"input":[` + question + `,{"type":"reasoning","encrypted_content":"private"},` + answer + `,` + next + `]}`, "", false},
		{"compaction", `{"input":[` + question + `,{"type":"compaction"},` + answer + `,` + next + `]}`, "", false},
		{"reference", `{"input":[` + question + `,{"type":"item_reference","id":"1"},` + answer + `,` + next + `]}`, "", false},
		{"resource", `{` + history + `,"tools":[{"type":"file_search","vector_store_ids":["vs_a"]}]}`, "", false},
		{"file", `{"input":[` + question + `,` + answer + `,{"role":"user","content":[{"type":"input_image","file_id":"file-a"}]}]}`, "", false},
		{"unsupported", `{"input":[` + question + `,{"type":"other"},` + answer + `,` + next + `]}`, "", false},
		{"unrecognized extension", `{` + history + `,"remote_object":"opaque"}`, "", false},
		{"unknown tool", `{` + history + `,"tools":[{"type":"new_remote_tool"}]}`, "", false},
		{"schema fields are literal", `{` + history + `,"tools":[{"type":"function","name":"read","parameters":{"type":"object","properties":{"id":{"type":"string"}}}}]}`, "", true},
		{"state", `{` + history + `,"client_metadata":{"x-codex-turn-state":"a"}}`, "", false},
		{"ambiguous", `{"input":[` + question + `,` + answer + `,{"role":"user","role":"assistant","content":"go"}]}`, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.ok, openAIWSIndependentFrame([]byte(tc.body), tc.warmupID, ""))
		})
	}
}

func TestWSReconnectToolBatch(t *testing.T) {
	const (
		header = `{"client_metadata":{"x-codex-turn-metadata":"{\"request_kind\":\"turn\",\"turn_id\":\"task1\"}"},"input":[{"role":"user","content":"go"},`
		a      = `{"type":"function_call","call_id":"a","name":"read","arguments":"{\"n\":9007199254740992}"}`
		b      = `{"type":"function_call","call_id":"b","name":"list","arguments":"{}"}`
		outA   = `{"type":"function_call_output","call_id":"a","output":"value"}`
		outB   = `{"type":"function_call_output","call_id":"b","output":"listed"}`
		both   = header + a + "," + b + "," + outB + "," + outA + `]}`
	)
	var batch openAIWSToolDelivery
	require.True(t, batch.add(gjson.Parse(a)))
	require.True(t, batch.add(gjson.Parse(b)))
	proof := batch.confirm("task1", gjson.Parse("["+b+","+a+"]"))
	require.NotEmpty(t, proof)
	withDecl := strings.Replace(both, `"input":[`, `"input":[`+wsReconnectDeclaration+",", 1)
	require.True(t, openAIWSIndependentFrame([]byte(withDecl), "", proof))
	require.False(t, openAIWSIndependentFrame([]byte(withDecl), "", ""))
	require.False(t, openAIWSIndependentFrame([]byte(wsResumeFull), "", proof))
	require.Empty(t, batch.confirm("task1", gjson.Result{}))
	require.Empty(t, batch.confirm("task1", gjson.Parse("["+a+"]")))
	require.Empty(t, batch.confirm("task1", gjson.Parse("["+a+","+b+","+b+"]")))
	require.Empty(t, batch.confirm("task1", gjson.Parse("["+wsPinnedReason+","+b+","+a+"]")))
	followup := strings.TrimSuffix(both, "]}") + `,{"role":"user","content":"check the result"}]}`
	next := strings.Replace(followup, "task1", "task2", 1)
	require.False(t, openAIWSIndependentFrame([]byte(followup), "", "stopped/"+proof))
	require.False(t, openAIWSIndependentFrame([]byte(next), "", proof))
	require.True(t, openAIWSIndependentFrame([]byte(next), "", "stopped/"+proof))
	require.False(t, openAIWSIndependentFrame([]byte(strings.Replace(next, "list", "edit", 1)), "", "stopped/"+proof))
	for _, tc := range []struct {
		name, frame string
		ok          bool
	}{
		{"parallel reversed results", both, true},
		{"earlier batch then parallel", strings.Replace(both, header, header+strings.Replace(a, `"a"`, `"prior"`, 1)+","+strings.Replace(outA, `"a"`, `"prior"`, 1)+",", 1), true},
		{"missing pair", header + b + "," + outB + `]}`, false},
		{"missing result", header + a + "," + b + "," + outA + `]}`, false},
		{"another task", strings.Replace(both, "task1", "task2", 1), false},
		{"wrong argument", strings.Replace(both, "9007199254740992", "9007199254740993", 1), false},
		{"duplicate key", strings.Replace(both, `{\"n\":`, `{\"n\":0,\"n\":`, 1), false},
		{"partial result", strings.Replace(both, `"output":"value"`, `"status":"in_progress","output":"value"`, 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.True(t, gjson.Valid(tc.frame))
			require.Equal(t, tc.ok, openAIWSIndependentFrame([]byte(tc.frame), "", proof))
		})
	}
}

func TestWSReconnectToolReplayScope(t *testing.T) {
	const past = `{"role":"user","content":"before"},{"type":"function_call","name":"read","call_id":"x","arguments":"{}"},{"type":"function_call_output","call_id":"x","output":"read"},{"role":"assistant","content":"done"},`
	const user = `{"role":"user","content":"next"}`
	const edit = `,{"type":"function_call","name":"edit","call_id":"y","arguments":"{}"},{"type":"function_call_output","call_id":"y","output":"edited"}`
	const readAgain = `{"item":{"type":"function_call","name":"read","call_id":"z","arguments":"{}"}}`
	var history openAIWSReconnectTools
	history.collect([]byte(`{"input":[`+past+user+edit+`]}`), "second")
	require.False(t, history.repeated("response.output_item.done", []byte(readAgain)), "an earlier task may have read the same file")
	require.True(t, history.repeated("response.output_item.done", []byte(strings.Replace(readAgain, "read", "edit", 1))))

	// A completed history with non-JSON arguments still reserves its old call ID.
	history = openAIWSReconnectTools{}
	history.collect([]byte(`{"input":[`+strings.Replace(past, "{}", "not-json", 1)+user+`]}`), "second")
	require.True(t, history.repeated("response.output_item.added", []byte(`{"item":{"call_id":"x"}}`)))
}

func TestWSReconnectThreadMatches(t *testing.T) {
	const (
		turn    = `{"thread_id":"t","request_kind":"turn"}`
		prewarm = `{"thread_id":"t","request_kind":"prewarm"}`
		body    = `{"client_metadata":{"x-codex-turn-metadata":"{\"thread_id\":\"t\",\"request_kind\":\"turn\"}"}}`
	)
	for _, tc := range []struct {
		name    string
		headers map[string]string
		frame   string
		ok      bool
	}{
		{"header", map[string]string{openAIWSThreadIDHeader: " t "}, `{}`, true},
		{"metadata header", map[string]string{openAIWSTurnMetadataHeader: turn}, `{}`, true},
		{"frame", nil, `{"client_metadata":{"thread_id":"t"}}`, true},
		{"frame metadata", nil, body, true},
		{"session only", nil, `{"session_id":"t"}`, false},
		{"window only", map[string]string{openAIWSWindowIDHeader: "t:0"}, `{}`, false},
		{"header conflicts with frame", map[string]string{openAIWSThreadIDHeader: "t"}, `{"client_metadata":{"thread_id":"other"}}`, false},
		{"header conflicts with metadata", map[string]string{openAIWSThreadIDHeader: "t", openAIWSTurnMetadataHeader: `{"thread_id":"other"}`}, body, false},
		{"window conflicts with thread", map[string]string{openAIWSWindowIDHeader: "other:0"}, body, false},
		{"nested window conflicts", map[string]string{openAIWSTurnMetadataHeader: `{"thread_id":"t","window_id":"other:0"}`}, body, false},
		{"malformed metadata", map[string]string{openAIWSThreadIDHeader: "t", openAIWSTurnMetadataHeader: "bad"}, `{}`, false},
		{"ambiguous thread", map[string]string{openAIWSTurnMetadataHeader: `{"thread_id":"other","thread_id":"t"}`}, `{}`, false},
		{"compaction header", map[string]string{openAIWSTurnMetadataHeader: `{"thread_id":"t","request_kind":"compaction"}`}, body, false},
		{"compaction frame", map[string]string{openAIWSTurnMetadataHeader: turn}, `{"client_metadata":{"x-codex-turn-metadata":"{\"request_kind\":\"compaction\"}"}}`, false},
		{"unknown kind", map[string]string{openAIWSTurnMetadataHeader: `{"thread_id":"t","request_kind":"future"}`}, `{}`, false},
		{"unscoped side request", nil, `{"client_metadata":{"thread_id":"t","request_kind":"memory"}}`, false},
		{"subagent", map[string]string{openAISubagentHeader: "guardian"}, body, false},
		{"prewarm", map[string]string{openAIWSTurnMetadataHeader: prewarm}, `{"generate":false,"input":[]}`, true},
		{"prewarm to turn", map[string]string{openAIWSTurnMetadataHeader: prewarm}, body, true},
		{"mislabeled prewarm", map[string]string{openAIWSTurnMetadataHeader: prewarm}, `{"generate":true}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newOpenAIWSExecutionScopeTestContext(tc.headers)
			require.Equal(t, tc.ok, openAIWSReconnectThreadMatches(c, []byte(tc.frame), "t"))
		})
	}
	c := newOpenAIWSExecutionScopeTestContext(map[string]string{openAIWSThreadIDHeader: "t"})
	c.Request.Header.Add(openAIWSThreadIDHeader, "other")
	require.False(t, openAIWSReconnectThreadMatches(c, []byte(body), "t"))
	require.False(t, openAIWSReconnectThreadMatches(nil, []byte(body), "other"))
	require.False(t, openAIWSReconnectThreadMatches(nil, []byte(body), ""))
}
