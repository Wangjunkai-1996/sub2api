package wsttft

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestWSTTFTLargeFrameKeepsOriginalSize(t *testing.T) {
	turn := NewTurn(Field("large"), nil)
	frame := []byte(`{"type":"response.output_text.delta","delta":"` + strings.Repeat("a", (1<<20)-60) + `"}`)
	turn.Observe("response.output_text.delta", frame, time.Second, true)
	require.Equal(t, 1000, *turn.FirstTokenMs)
	require.Equal(t, frame, turn.ForClient(frame))
}

func TestWSTTFTOnlyFirstCommittedFrame(t *testing.T) {
	field := Field("0123456789abcdef0123456789abcdef")
	turn := NewTurn(field, []byte(`{"type":"response.create"}`))
	start := []byte(`{"type":"response.created"}`)
	empty := []byte(`{"type":"response.output_text.delta","delta":""}`)
	content := []byte(`{"type":"response.output_text.delta","delta":"字"}`)
	original := string(content)
	turn.Observe("response.created", start, 3*time.Millisecond, false)
	turn.Observe("response.output_text.delta", empty, 7*time.Millisecond, true)
	turn.Observe("response.output_text.delta", []byte(`{"delta":"partial"`), 10*time.Millisecond, true)
	require.Nil(t, turn.FirstTokenMs)
	turn.Observe("response.output_text.delta", content, 126*time.Millisecond, true)
	turn.Observe("response.output_text.delta", content, 780*time.Millisecond, true)
	require.Equal(t, 126, *turn.FirstTokenMs)
	require.Equal(t, start, turn.ForClient(start))
	require.Equal(t, empty, turn.ForClient(empty))
	require.Equal(t, `{"type":"response.output_text.delta","delta":"字","_kkai_ttft_ms_3eb1bd439947eb762998e566":126}`, string(turn.ForClient(content)))
	require.Equal(t, original, string(content))
	require.Equal(t, original, string(turn.ForClient(content)))
	warmup := NewTurn(field, []byte(`{"type":"response.create","generate":false}`))
	warmup.Observe("response.output_text.delta", content, time.Second, true)
	require.Nil(t, warmup.FirstTokenMs)
	require.Equal(t, original, string(warmup.ForClient(content)))
	legacy := NewTurn("", nil)
	legacy.Observe("response.output_text.delta", content, 9*time.Millisecond, true)
	require.Equal(t, 9, *legacy.FirstTokenMs)
	require.Equal(t, original, string(legacy.ForClient(content)))
}
