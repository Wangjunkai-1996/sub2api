package service

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"image"
	"image/color/palette"
	"image/gif"
	"image/png"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func TestPrivateImageProtocolSSE(t *testing.T) {
	var pngBytes bytes.Buffer
	require.NoError(t, png.Encode(&pngBytes, image.NewRGBA(image.Rect(0, 0, 4, 4))))
	b64 := base64.StdEncoding.EncodeToString(pngBytes.Bytes())
	var gifBytes bytes.Buffer
	imageFrame := image.NewPaletted(image.Rect(0, 0, 4, 4), palette.Plan9)
	require.NoError(t, gif.EncodeAll(&gifBytes, &gif.GIF{
		Image: []*image.Paletted{imageFrame, imageFrame},
		Delay: []int{1, 2},
	}))
	gifBase64 := base64.StdEncoding.EncodeToString(gifBytes.Bytes())

	frame := func(eventType, fmtName, size, encoded string) string {
		// The additional data line is part of one SSE event.
		return fmt.Sprintf("event: %s\r\ndata: {\"type\":%q,\"created_at\":1797120000,\r\ndata: \"size\":%q,\"output_format\":%q,\"b64_json\":%q,\"upstream_only\":\"redacted\"}\r\n\r\n",
			eventType, eventType, size, fmtName, encoded)
	}
	generation := frame("image_generation.completed", "png", "4x4", b64)
	editEvent := frame("image_edit.completed", "png", "4x4", b64)
	malformed := frame("image_generation.completed", "png", "4x4", b64+"!!!!")
	wrongSize := frame("image_generation.completed", "png", "9x9", b64)
	wrongFormat := frame("image_generation.completed", "unknown", "4x4", b64)
	duplicateImageKey := strings.Replace(generation, `"created_at":1797120000`, `"created_at":1,"created_at":1797120000`, 1)
	complete := "event: image_batch.completed\ndata: {\"type\":\"image_batch.completed\",\"summary\":{\"outcome\":\"complete\",\"requested_images\":1,\"response_images\":1,\"reason\":null}}\n\n"
	partial := "event: image_batch.completed\ndata: {\"type\":\"image_batch.completed\",\"summary\":{\"outcome\":\"partial\",\"requested_images\":4,\"response_images\":2,\"reason\":\"result_timeout\"}}\n\n"

	summaryStart := `"summary":{"outcome":"complete"`
	duplicateSummaryKey := strings.Replace(complete, summaryStart, `"summary":{},`+summaryStart, 1)
	const done = "data: [DONE]\n\n"
	const privateError = "event: error\ndata: {\"type\":\"error\",\"secret\":\"upstream-secret\"}\n\n"

	for _, tc := range []struct {
		name      string
		wire      string
		requested int
		count     int
		format    string
		encoded   string
		edits     bool
		valid     bool
		limited   bool
	}{
		{name: "edit and clean tail", wire: editEvent + complete + done, requested: 1, count: 1, edits: true, valid: true},
		{name: "generation and clean tail", wire: generation + complete + done, requested: 1, count: 1, valid: true},
		{name: "animated GIF counts as one image", wire: frame("image_generation.completed", "gif", "4x4", gifBase64) + complete + done, requested: 1, count: 1, format: "gif", encoded: gifBase64, valid: true},
		{name: "actual image format cannot contradict event format", wire: frame("image_generation.completed", "gif", "4x4", b64) + complete + done, requested: 1, format: "gif"},
		{name: "partial identical images count individually", wire: generation + generation + partial + done, requested: 4, count: 2, valid: true},
		{name: "truncated after two events", wire: generation + generation, requested: 4, count: 2},
		{name: "unfinished image is not counted", wire: generation + strings.TrimSuffix(generation, "\r\n"), requested: 4, count: 1},
		{name: "whole frame required for first image", wire: strings.TrimSuffix(generation, "\r\n"), requested: 4},
		{name: "summary missing", wire: generation + done, requested: 1, count: 1},
		{name: "done missing", wire: generation + complete, requested: 1, count: 1},
		{name: "done missing terminating blank", wire: generation + complete + strings.TrimSuffix(done, "\n"), requested: 1, count: 1},
		{name: "summary repeated", wire: generation + complete + complete + done, requested: 1, count: 1},
		{name: "done repeated", wire: generation + complete + done + done, requested: 1, count: 1},
		{name: "summary before image", wire: complete + generation + done, requested: 1},
		{name: "image after summary", wire: generation + generation + partial + generation + done, requested: 4, count: 2},
		{name: "image after done", wire: generation + complete + done + generation, requested: 1, count: 1},
		{name: "trailing incomplete frame after done", wire: generation + complete + done + "event: unexpected\ndata: {}\n", requested: 1, count: 1},
		{name: "trailing comment after done", wire: generation + complete + done + ": ignored\n\n", requested: 1, count: 1, valid: true},
		{name: "duplicate event lines", wire: generation + "event: image_generation.completed\n" + generation, requested: 4, count: 1},
		{name: "blank duplicate event line", wire: generation + "event:\n" + generation, requested: 4, count: 1},
		{name: "duplicate image key", wire: generation + duplicateImageKey, requested: 4, count: 1},
		{name: "duplicate summary key", wire: generation + duplicateSummaryKey + done, requested: 1, count: 1},
		{name: "excess images are unconfirmed", wire: generation + generation + complete + done, requested: 1, count: 1},
		{name: "contradictory image count", wire: generation + partial + done, requested: 4, count: 1},
		{name: "contradictory requested count", wire: generation + complete + done, requested: 4, count: 1},
		{name: "empty", requested: 1},
		{name: "only done", wire: done, requested: 1},
		{name: "unknown event before image", wire: privateError + generation + complete + done, requested: 1},
		{name: "unknown event after image", wire: generation + privateError, requested: 4, count: 1},
		{name: "malformed base64 after image", wire: generation + malformed, requested: 4, count: 1},
		{name: "mismatched reported dimensions", wire: generation + wrongSize, requested: 4, count: 1},
		{name: "unknown format", wire: generation + wrongFormat, requested: 4, count: 1},
		{name: "line limit", wire: generation + "data: " + strings.Repeat("a", 512), requested: 4, count: 1, limited: true},
		{name: "event line limit", wire: generation + strings.Repeat(": no event yet\n", 6), requested: 4, count: 1, limited: true},
		{name: "combined data line size limit", wire: generation + strings.Repeat("data: "+strings.Repeat("a", 252)+"\n", 2), requested: 4, count: 1, limited: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{}
			cfg.Gateway.MaxLineSize = 512
			if tc.format == "gif" {
				cfg.Gateway.MaxLineSize = 4096
			}
			cfg.Gateway.SSEEventMaxLines = 5
			svc := &OpenAIGatewayService{cfg: cfg}
			c, recorder := newOpenAIImagesTestContext(t, nil)
			resp := &http.Response{
				StatusCode: http.StatusOK,
				Header: http.Header{
					"Content-Type":    {"text/event-stream"},
					"Cache-Control":   {"no-cache"},
					"X-Upstream-Only": {"hidden"},
				},
				Body: io.NopCloser(iotest.OneByteReader(strings.NewReader(tc.wire))),
			}
			parsed := &OpenAIImagesRequest{N: tc.requested, OutputFormat: tc.format}
			if parsed.OutputFormat == "" {
				parsed.OutputFormat = "png"
			}
			if tc.edits {
				parsed.Endpoint = openAIImagesEditsEndpoint
			}
			if tc.count != 0 {
				c.Header("Content-Length", "200")
			}
			usage, count, sizes, firstToken, err := svc.handlePrivateImageV2SSE(resp, c, time.Now(), parsed)
			require.Equal(t, OpenAIUsage{}, usage)
			require.Equal(t, tc.count, count)
			require.Len(t, sizes, tc.count)
			for _, size := range sizes {
				require.Equal(t, "4x4", size)
			}
			body := recorder.Body.String()
			switch {
			case tc.valid:
				require.NoError(t, err)
				require.Equal(t, 1, strings.Count(body, done))
				require.True(t, strings.HasSuffix(body, done))
			case tc.limited:
				require.ErrorIs(t, err, errSSETransportLimit)
				require.NotContains(t, body, done)
			default:
				require.ErrorIs(t, err, errPrivateImageV2Protocol)
				require.NotContains(t, body, done)
			}
			if tc.count == 0 {
				require.Nil(t, firstToken)
				require.False(t, c.Writer.Written())
				require.Empty(t, recorder.Header().Get("Content-Type"))
				require.Empty(t, body)
			} else {
				require.NotNil(t, firstToken)
				require.Equal(t, http.StatusOK, recorder.Code)
				require.Equal(t, "text/event-stream", recorder.Header().Get("Content-Type"))
				require.Equal(t, "no-cache", recorder.Header().Get("Cache-Control"))
				require.Equal(t, tc.count, strings.Count(body, "event: "+openAIImagesStreamPrefix(parsed)+".completed\n"))
				encoded := tc.encoded
				if encoded == "" {
					encoded = b64
				}
				require.Equal(t, tc.count, strings.Count(body, encoded))
			}
			require.Empty(t, recorder.Header().Get("X-Upstream-Only"))
			require.Empty(t, recorder.Header().Get("Content-Length"))
			for _, privateValue := range []string{"image_batch.completed", "summary", "result_timeout", "upstream_only", "upstream-secret"} {
				require.NotContains(t, body, privateValue)
			}
		})
	}

	t.Run("idle and keepalive", func(t *testing.T) {
		for _, sendImage := range []bool{false, true} {
			synctest.Test(t, func(t *testing.T) {
				cfg := &config.Config{}
				cfg.Gateway.ImageStreamDataIntervalTimeout = 3
				cfg.Gateway.ImageStreamKeepaliveInterval = 1
				svc := &OpenAIGatewayService{cfg: cfg}
				c, recorder := newOpenAIImagesTestContext(t, nil)
				reader, writer := io.Pipe()
				defer reader.Close()
				defer writer.Close()
				resp := &http.Response{StatusCode: http.StatusOK, Body: reader}
				parsed := &OpenAIImagesRequest{N: 1, OutputFormat: "png"}
				start := time.Now()
				if sendImage {
					go func() {
						time.Sleep(2 * time.Second)
						_, _ = io.WriteString(writer, generation)
					}()
				}
				_, count, _, _, err := svc.handlePrivateImageV2SSE(resp, c, start, parsed)
				require.ErrorIs(t, err, errPrivateImageV2Protocol)
				if !sendImage {
					require.Zero(t, count)
					require.Equal(t, 3*time.Second, time.Since(start))
					require.False(t, c.Writer.Written())
					return
				}
				require.Equal(t, 1, count)
				require.Equal(t, 5*time.Second, time.Since(start))
				require.True(t, strings.HasPrefix(recorder.Body.String(), "event: image_generation.completed\n"))
				require.Contains(t, recorder.Body.String(), ":\n\n")
				require.NotContains(t, recorder.Body.String(), done)
			})
		}
	})
}
