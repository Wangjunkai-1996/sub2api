package service

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/Wei-Shaw/sub2api/internal/util/responseheaders"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
	"go.uber.org/zap"
)

var errPrivateImageV2Protocol = errors.New("private image service returned an invalid v2 result")

type privateImageV2Summary struct {
	outcome   string
	requested int
	delivered int
	reason    string
}

func privateImageV2Integer(value gjson.Result) (int, bool) {
	if value.Type != gjson.Number {
		return 0, false
	}
	n, err := strconv.Atoi(value.Raw)
	return n, err == nil
}

func parsePrivateImageV2Summary(raw []byte, requested, delivered int, failureCode string) (privateImageV2Summary, error) {
	root := gjson.ParseBytes(raw)
	if !gjson.ValidBytes(raw) || !root.IsObject() || len(root.Map()) != 4 ||
		!readUniqueImageFailureJSON(json.NewDecoder(bytes.NewReader(raw))) {
		return privateImageV2Summary{}, errPrivateImageV2Protocol
	}
	outcome, reason := root.Get("outcome"), root.Get("reason")
	want, got := root.Get("requested_images"), root.Get("response_images")
	n, validN := privateImageV2Integer(want)
	count, validCount := privateImageV2Integer(got)
	if outcome.Type != gjson.String || !reason.Exists() || requested < 1 || requested > openAIImagesMaxN ||
		!validCount || count != delivered || count < 0 || count > requested {
		return privateImageV2Summary{}, errPrivateImageV2Protocol
	}
	matchesRequest := validN && n == requested
	summary := privateImageV2Summary{outcome: outcome.Str, requested: n, delivered: count, reason: reason.Str}
	switch outcome.Str {
	case "complete":
		if failureCode == "" && matchesRequest && count == requested && reason.Type == gjson.Null {
			return summary, nil
		}
	case "partial":
		if failureCode == "" && matchesRequest && count > 0 && count < requested {
			switch reason.Str {
			case "capacity", "request_deadline", "result_timeout", "processing_failed", "mixed", "unknown":
				return summary, nil
			}
		}
	case "failed":
		if failureCode != "" && count == 0 && reason.Type == gjson.String && reason.Str == failureCode &&
			(matchesRequest || want.Exists() && want.Type == gjson.Null) {
			return summary, nil
		}
	}
	return privateImageV2Summary{}, errPrivateImageV2Protocol
}

func recordPrivateImageV2Summary(ctx context.Context, summary privateImageV2Summary) {
	logger.FromContext(ctx).Info("openai.images.private_v2_summary",
		zap.String("outcome", summary.outcome), zap.Int("requested_images", summary.requested),
		zap.Int("response_images", summary.delivered), zap.String("reason", summary.reason))
}

func validPrivateImageV2Base64(encoded string) bool {
	if len(encoded) == 0 || len(encoded)%4 != 0 || strings.ContainsAny(encoded, "\r\n") {
		return false
	}
	_, err := io.Copy(io.Discard, base64.NewDecoder(base64.StdEncoding.Strict(), strings.NewReader(encoded)))
	return err == nil
}

// The v2 envelope must be valid before the existing v1 error proof is applied.
func privateImageV2ErrorBody(body []byte, requested int) ([]byte, error) {
	root := gjson.ParseBytes(body)
	if !utf8.Valid(body) || !gjson.ValidBytes(body) || !root.IsObject() || len(root.Map()) != 2 ||
		!readUniqueImageFailureJSON(json.NewDecoder(bytes.NewReader(body))) {
		return nil, errPrivateImageV2Protocol
	}
	imgError, summary := root.Get("error"), root.Get("summary")
	code := imgError.Get("code")
	if !imgError.IsObject() || code.Type != gjson.String {
		return nil, errPrivateImageV2Protocol
	}
	if _, err := parsePrivateImageV2Summary([]byte(summary.Raw), requested, 0, code.Str); err != nil {
		return nil, err
	}
	return append(append([]byte("{\"error\":"), imgError.Raw...), '}'), nil
}

type privateImageV2JSONOutput struct {
	Created int                         `json:"created"`
	Data    []privateImageV2InlineImage `json:"data"`
}

type privateImageV2InlineImage struct {
	Base64 string `json:"b64_json"`
}

func privateImageV2JSONBody(body []byte, requested int) (privateImageV2JSONOutput, privateImageV2Summary, error) {
	root := gjson.ParseBytes(body)
	data := root.Get("data")
	if !utf8.Valid(body) || !gjson.ValidBytes(body) || !root.IsObject() || !data.IsArray() ||
		!readUniqueImageFailureJSON(json.NewDecoder(bytes.NewReader(body))) {
		return privateImageV2JSONOutput{}, privateImageV2Summary{}, errPrivateImageV2Protocol
	}
	created, validCreated := privateImageV2Integer(root.Get("created"))
	output := privateImageV2JSONOutput{Created: max(0, created)}
	valid := validCreated && created >= 0 && len(root.Map()) == 3 && !root.Get("error").Exists()
	data.ForEach(func(_, item gjson.Result) bool {
		image := item.Get("b64_json")
		if !item.IsObject() || !validPrivateImageV2Base64(image.Str) || len(output.Data) >= requested {
			valid = false
			return true
		}
		if len(item.Map()) != 1 {
			valid = false
		}
		output.Data = append(output.Data, privateImageV2InlineImage{Base64: image.Str})
		return true
	})
	summary, err := parsePrivateImageV2Summary([]byte(root.Get("summary").Raw), requested, len(output.Data), "")
	if !valid || err != nil || len(output.Data) == 0 {
		return output, privateImageV2Summary{}, errPrivateImageV2Protocol
	}
	return output, summary, nil
}

func isPrivateImageV2JSON(resp *http.Response) bool {
	contentType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	return err == nil && contentType == "application/json"
}

func (s *OpenAIGatewayService) handlePrivateImageV2JSON(ctx context.Context, resp *http.Response, c *gin.Context, account *Account, parsed *OpenAIImagesRequest) (int, error) {
	if resp.StatusCode != http.StatusOK || !isPrivateImageV2JSON(resp) {
		parsed.hasUnprovenOutcome = true
		return 0, stopWebImageFailover(c, account, resp, "")
	}
	body, err := ReadUpstreamResponseBody(resp.Body, s.cfg, c, nil)
	if err != nil {
		parsed.hasUnprovenOutcome = true
		return 0, stopWebImageFailover(c, account, resp, "")
	}
	output, summary, err := privateImageV2JSONBody(body, parsed.N)
	if err != nil {
		parsed.hasUnprovenOutcome = true
		if len(output.Data) == 0 {
			return 0, stopWebImageFailover(c, account, resp, "")
		}
		recordWebImageHTTPError(c, account, resp, errPrivateImageV2Protocol.Error())
	} else {
		recordPrivateImageV2Summary(ctx, summary)
	}
	responseheaders.WriteFilteredHeaders(c.Writer.Header(), resp.Header, s.responseHeaderFilter)
	c.Writer.Header().Del("Content-Length")
	c.Writer.Header().Del("Content-Encoding")
	c.Writer.Header().Del("ETag")
	contentType := "application/json"
	if s.cfg != nil && !s.cfg.Security.ResponseHeaders.Enabled {
		contentType = resp.Header.Get("Content-Type")
	}
	c.Header("Content-Type", contentType)
	encoded, marshalErr := json.Marshal(output)
	if marshalErr != nil {
		return 0, marshalErr
	}
	if parsed.DeferPrivateJSON {
		parsed.privateJSON = encoded
	} else {
		c.Data(http.StatusOK, contentType, encoded)
	}
	return len(output.Data), err
}

// TakePrivateJSON transfers the already validated response to the handler.
// Neither the durable intent nor a queued task retains the image.
func (r *OpenAIImagesRequest) TakePrivateJSON() []byte {
	body := r.privateJSON
	r.privateJSON = nil
	return body
}

func (s *OpenAIGatewayService) RequireImageUsageIntent(key *APIKey) bool {
	return s.cfg == nil || s.cfg.RunMode != config.RunModeSimple || simpleModeKeyRateLimitBillingEnabled(s.cfg, key)
}
