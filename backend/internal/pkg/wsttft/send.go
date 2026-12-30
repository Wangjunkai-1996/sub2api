package wsttft

import (
	"time"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// Turn is owned by a single upstream attempt. Measure at read time, then
// annotate only a committed frame, after staging and replay checks.
type Turn struct {
	Field        string
	FirstTokenMs *int
	warmup       bool
}

func NewTurn(field string, create []byte) Turn {
	return Turn{Field: field, warmup: field != "" && gjson.GetBytes(create, "generate").Type == gjson.False}
}

func (t *Turn) Observe(event string, data []byte, elapsed time.Duration, legacyToken bool) {
	if t.FirstTokenMs != nil || t.warmup || elapsed < 0 {
		return
	}
	ms := int(elapsed.Milliseconds())
	if t.Field != "" {
		if !StartsOutput(event, data) || !gjson.ValidBytes(data) {
			return
		}
		ms = int(Millis(elapsed))
	} else if !legacyToken {
		return
	}
	t.FirstTokenMs = &ms
}

func (t *Turn) ForClient(data []byte) []byte {
	if t.Field == "" || t.FirstTokenMs == nil || !StartsOutput(gjson.GetBytes(data, "type").Str, data) {
		return data
	}
	// Don't grow a large first frame past a receiver's 1 MiB read limit.
	// NewAPI measures locally whenever this extension is absent.
	field := t.Field
	t.Field = ""
	if len(data) > (1<<20)-128 || *t.FirstTokenMs <= 0 {
		return data
	}
	annotated, err := sjson.SetBytes(data, field, *t.FirstTokenMs)
	if err != nil {
		return data
	}
	return annotated
}
