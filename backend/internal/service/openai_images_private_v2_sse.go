package service

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Wei-Shaw/sub2api/internal/util/responseheaders"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

type privateImageV2CompletedEvent struct {
	Type         string `json:"type"`
	CreatedAt    int    `json:"created_at"`
	Size         string `json:"size"`
	OutputFormat string `json:"output_format"`
	Base64       string `json:"b64_json"`
}

func (event privateImageV2CompletedEvent) valid(expectedFormat string) bool {
	switch event.OutputFormat {
	case "png", "jpeg", "webp", "gif":
	default:
		return false
	}
	if (expectedFormat != "" && event.OutputFormat != expectedFormat) || event.Size == "" ||
		len(event.Base64) < 24 || !validPrivateImageV2Base64(event.Base64) {
		return false
	}
	var signature [18]byte
	_, err := base64.StdEncoding.Decode(signature[:], []byte(event.Base64[:24]))
	return err == nil && http.DetectContentType(signature[:]) == "image/"+event.OutputFormat &&
		detectOpenAIImageResultSize(event.Base64) == event.Size
}

func (s *OpenAIGatewayService) handlePrivateImageV2SSE(
	resp *http.Response, c *gin.Context, startTime time.Time, parsed *OpenAIImagesRequest,
) (OpenAIUsage, int, []string, *int, error) {
	usage := OpenAIUsage{} // Private v2 does not carry token usage.
	flusher, canFlush := c.Writer.(http.Flusher)
	if !canFlush || resp.StatusCode != http.StatusOK || parsed.N < 1 || parsed.N > openAIImagesMaxN {
		return usage, 0, nil, nil, errPrivateImageV2Protocol
	}

	var sizes []string
	var firstTokenMs *int
	var parser openAICompatSSEFrameParser
	var summary privateImageV2Summary
	var sawEventField, sawSummary, sawDone, clientDisconnected bool
	var lastWriteAt time.Time
	imageEvent := openAIImagesStreamPrefix(parsed) + ".completed"

	// Read at most one line ahead and reuse the existing line and event limits.
	// The forwarding caller closes resp.Body if we stop while ReadLine is blocked.
	type readEvent struct {
		line string
		err  error
	}
	lines, stop := make(chan readEvent), make(chan struct{})
	defer close(stop)
	go func() {
		reader := newBoundedSSELineReader(resp.Body, s.cfg)
		for {
			line, err := reader.ReadLineString()
			select {
			case lines <- readEvent{line: line, err: err}:
			case <-stop:
				return
			}
			if err != nil {
				return
			}
		}
	}()

	var idle *time.Timer
	var idleCh <-chan time.Time
	idleInterval := s.openAIImageStreamDataInterval()
	if idleInterval > 0 {
		idle = time.NewTimer(idleInterval)
		defer idle.Stop()
		idleCh = idle.C
	}
	keepalive := s.openAIImageStreamKeepaliveInterval()
	var keepaliveCh <-chan time.Time
	if keepalive > 0 {
		ticker := time.NewTicker(keepalive)
		defer ticker.Stop()
		keepaliveCh = ticker.C
	}

	for {
		select {
		case ev := <-lines:
			if ev.err != nil {
				// Do not dispatch an unterminated event at EOF.
				if ev.err == io.EOF && ev.line == "" && sawDone {
					recordPrivateImageV2Summary(c.Request.Context(), summary)
					s.tryWriteOpenAIImagesStreamEvent(c, flusher, &clientDisconnected, &lastWriteAt, "", []byte("[DONE]"))
					return usage, len(sizes), sizes, firstTokenMs, nil
				}
				if errors.Is(ev.err, errSSETransportLimit) {
					return usage, len(sizes), sizes, firstTokenMs, errSSETransportLimit
				}
				return usage, len(sizes), sizes, firstTokenMs, errPrivateImageV2Protocol
			}
			if idle != nil {
				idle.Reset(idleInterval)
			}
			line := strings.TrimRight(ev.line, "\r\n")
			if sawDone {
				if line == "" || strings.HasPrefix(line, ":") {
					continue
				}
				return usage, len(sizes), sizes, firstTokenMs, errPrivateImageV2Protocol
			}
			if line == "" {
				sawEventField = false
			} else if _, isEvent := extractOpenAISSEEventLine(line); isEvent {
				if sawEventField {
					return usage, len(sizes), sizes, firstTokenMs, errPrivateImageV2Protocol
				}
				sawEventField = true
			}
			frame, complete := parser.AddLine(line)
			if !complete {
				continue
			}
			if strings.TrimSpace(frame.Data) == "[DONE]" {
				if !sawSummary || frame.EventType != "" {
					return usage, len(sizes), sizes, firstTokenMs, errPrivateImageV2Protocol
				}
				sawDone = true
				continue
			}

			body := gjson.Parse(frame.Data)
			if sawSummary || !utf8.ValidString(frame.Data) || !gjson.Valid(frame.Data) || !body.IsObject() ||
				body.Get("type").Str != frame.EventType || !readUniqueImageFailureJSON(json.NewDecoder(strings.NewReader(frame.Data))) {
				return usage, len(sizes), sizes, firstTokenMs, errPrivateImageV2Protocol
			}
			switch frame.EventType {
			case "image_batch.completed":
				var err error
				summary, err = parsePrivateImageV2Summary([]byte(body.Get("summary").Raw), parsed.N, len(sizes), "")
				if err != nil || len(sizes) == 0 || len(body.Map()) != 2 {
					return usage, len(sizes), sizes, firstTokenMs, errPrivateImageV2Protocol
				}
				sawSummary = true
			case imageEvent:
				created, validCreated := privateImageV2Integer(body.Get("created_at"))
				event := privateImageV2CompletedEvent{
					Type: imageEvent, CreatedAt: created, Size: body.Get("size").Str,
					OutputFormat: body.Get("output_format").Str, Base64: body.Get("b64_json").Str,
				}
				if len(sizes) >= parsed.N || body.Get("summary").Exists() || !validCreated || created < 0 ||
					!event.valid(parsed.OutputFormat) {
					return usage, len(sizes), sizes, firstTokenMs, errPrivateImageV2Protocol
				}
				if firstTokenMs == nil {
					ms := int(time.Since(startTime).Milliseconds())
					firstTokenMs = &ms
					responseheaders.WriteFilteredHeaders(c.Writer.Header(), resp.Header, s.responseHeaderFilter)
					c.Writer.Header().Del("Content-Encoding")
					c.Writer.Header().Del("Content-Length")
					c.Writer.Header().Del("ETag")
					c.Status(http.StatusOK)
					c.Header("Content-Type", "text/event-stream")
				}
				sizes = append(sizes, event.Size)
				publicPayload, _ := json.Marshal(event)
				s.tryWriteOpenAIImagesStreamEvent(c, flusher, &clientDisconnected, &lastWriteAt, imageEvent, publicPayload)
			default:
				return usage, len(sizes), sizes, firstTokenMs, errPrivateImageV2Protocol
			}
		case <-idleCh:
			return usage, len(sizes), sizes, firstTokenMs, errPrivateImageV2Protocol
		case <-keepaliveCh:
			if len(sizes) != 0 && !clientDisconnected && time.Since(lastWriteAt) >= keepalive {
				if _, err := io.WriteString(c.Writer, ":\n\n"); err != nil {
					clientDisconnected = true
				} else {
					flusher.Flush()
					lastWriteAt = time.Now()
				}
			}
		}
	}
}
