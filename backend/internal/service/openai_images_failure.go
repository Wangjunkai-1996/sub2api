package service

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const openAIImagesFailureMessageMaxBytes = 2048

const (
	ChatGPTWebImageUncertainOutcome GatewayFailureReason = "chatgpt_web_image_uncertain_outcome"
	ChatGPTWebImageAdmissionBusy    GatewayFailureReason = "chatgpt_web_image_admission_busy"
)

// WebImageRetryAfter validates the private image service's single admission hint.
// A longer valid hint is still useful to the caller.
func WebImageRetryAfter(headers http.Header, now time.Time) (string, time.Duration) {
	values := headers.Values("Retry-After")
	if len(values) != 1 || len(values[0]) > 128 {
		return "", 0
	}
	raw := strings.Trim(values[0], " \t")
	const maxDelay = 7 * 24 * time.Hour
	if seconds, err := strconv.ParseUint(raw, 10, 32); err == nil {
		delay := time.Duration(seconds) * time.Second
		if delay <= maxDelay {
			return strconv.FormatUint(seconds, 10), delay
		}
		return "", 0
	}
	at, err := http.ParseTime(raw)
	delay := at.Sub(now)
	if err != nil || delay <= 0 || delay > maxDelay {
		return "", 0
	}
	return at.UTC().Format(http.TimeFormat), delay
}

var (
	imageFailureAuthorization = regexp.MustCompile(`(?i)\bauthorization\s*["']?\s*[:=]\s*(?:"[^"\r\n]*"|'[^'\r\n]*'|[^,;}\r\n]+)`)
	imageFailureAuthScheme    = regexp.MustCompile(`(?i)\b(?:bearer|basic)\s+[^\s"',;}]+`)
	imageFailureCredential    = regexp.MustCompile(`(?i)\b(?:api[_-]?key|access[_-]?token|refresh[_-]?token|client[_-]?secret|token|secret|password|passwd|credential)\s*["']?\s*[:=]\s*(?:"[^"\r\n]*"|'[^'\r\n]*'|[^,;}\r\n]+)`)
	imageFailureAPIKey        = regexp.MustCompile(`\bsk-[A-Za-z0-9_-]+`)
	imageFailureURL           = regexp.MustCompile(`(?i)\b[a-z][a-z0-9+.-]*://[^\s<>"']+`)
	imageFailureIP            = regexp.MustCompile(`\b(?:[0-9]{1,3}\.){3}[0-9]{1,3}(?::[0-9]+)?\b|\[[0-9a-fA-F:]+\](?::[0-9]+)?`)
	imageFailureIdentifier    = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,128}$`)
	imageFailureMarkup        = regexp.MustCompile(`(?is)^\s*<(?:!doctype|\?xml|/?[a-z][a-z0-9]*(?:\s|>))`)
)

// Image rejection evidence is scoped to the synchronous Images endpoint. Each
// actual provider POST remains outstanding until we see an explicit rejection
// or the transport proves it never sent the request. Account and batch retries
// share the same counter, even when the parsed request is copied.
type imageRejectionEvidence struct {
	outstanding              int
	lastRateLimited          bool
	possiblySubmitted        int
	dispatches               map[int]int
	currentSlot              int
	currentOutstanding       bool
	currentPossiblySubmitted bool
	requiresProof            func() bool
}

const imageRejectionEvidenceKey = "openai_images_rejection_evidence"

func (r *OpenAIImagesRequest) TrackRateLimitRejections(c *gin.Context) {
	r.rejectionEvidence = &imageRejectionEvidence{}
	c.Set(imageRejectionEvidenceKey, r.rejectionEvidence)
}

func (e *imageRejectionEvidence) dispatch(slot int) {
	if e == nil {
		return
	}
	if e.dispatches == nil {
		e.dispatches = make(map[int]int)
	}
	e.currentSlot = slot
	e.currentOutstanding = true
	e.currentPossiblySubmitted = true
	e.outstanding++
	e.possiblySubmitted++
	e.dispatches[slot]++
	e.lastRateLimited = false
}

func (e *imageRejectionEvidence) rejected(rateLimited bool) {
	if e != nil && e.currentOutstanding {
		e.currentOutstanding = false
		e.outstanding--
		e.lastRateLimited = rateLimited
	}
}

// A legacy terminal error can finish an Images failure without proving that
// the provider declined to start work. Only admission evidence clears both.
func (e *imageRejectionEvidence) notSubmitted(rateLimited bool) {
	if e != nil && e.currentPossiblySubmitted {
		e.rejected(rateLimited)
		e.currentPossiblySubmitted = false
		e.possiblySubmitted--
	}
}

func (e *imageRejectionEvidence) notSent() {
	if e != nil && e.currentPossiblySubmitted {
		e.notSubmitted(false)
		e.dispatches[e.currentSlot]--
	}
}

// SetImageRetryScope resolves the configured route on the first retry decision.
// The result is request-local and includes paused bindings.
func (s *OpenAIGatewayService) SetImageRetryScope(ctx context.Context, groupID *int64, model string, parsed *OpenAIImagesRequest) {
	parsed.rejectionEvidence.requiresProof = sync.OnceValue(func() bool {
		if s.accountRepo == nil {
			return true
		}
		id := AccountListGroupUngrouped
		if s.cfg.UsesSharedSimpleModePool() {
			id = 0
		} else if groupID != nil {
			id = *groupID
		}
		accounts, err := s.accountRepo.ListAllWithFilters(ctx, PlatformOpenAI, AccountTypeAPIKey, "", "", id, "")
		if err != nil {
			return true
		}
		for i := range accounts {
			account := &accounts[i]
			if IsChatGPTWebImageAccount(account) && account.IsModelSupported(model) {
				return true
			}
		}
		return false
	})
}

// ImageRetryBlocked distinguishes an unconfirmed submission from a spent
// alternate budget on a mixed route.
func (r *OpenAIImagesRequest) ImageRetryBlocked() (blocked, outcomeUnknown bool) {
	if !r.requiresImageAdmissionProof() {
		return false, false
	}
	e := r.rejectionEvidence
	if e.possiblySubmitted > 0 {
		return true, true
	}
	for _, attempts := range e.dispatches {
		if attempts > 1 {
			return true, false
		}
	}
	return false, false
}

func (r *OpenAIImagesRequest) requiresImageAdmissionProof() bool {
	e := r.rejectionEvidence
	return e != nil && e.requiresProof != nil && e.requiresProof()
}

func imageRequestRequiresAdmissionProof(c *gin.Context) bool {
	if v, ok := c.Get(imageRejectionEvidenceKey); ok {
		e, _ := v.(*imageRejectionEvidence)
		return e != nil && e.requiresProof != nil && e.requiresProof()
	}
	return false
}

func trustedOpenAIImageHTTPResponse(outbound *http.Request, resp *http.Response, oauth bool) bool {
	if outbound == nil || outbound.URL == nil || outbound.Method != http.MethodPost ||
		resp == nil || resp.Request == nil || resp.Request.URL == nil || resp.Request.Method != http.MethodPost ||
		resp.Request.Response != nil || resp.Request.URL.String() != outbound.URL.String() {
		return false
	}
	u := resp.Request.URL
	if u.Scheme != "https" || u.User != nil {
		return false
	}
	switch u.Host {
	case "api.openai.com":
		return !oauth && (u.Path == openAIImagesGenerationsEndpoint || u.Path == openAIImagesEditsEndpoint)
	case "chatgpt.com":
		return oauth && (u.Path == "/backend-api/codex/responses" || u.Path == "/backend-api/codex/images/generations" || u.Path == "/backend-api/codex/images/edits")
	default:
		return false
	}
}

const imageRetryExhaustedKey = "openai_images_retry_exhausted"

func MarkOpenAIImagesRetryExhausted(c *gin.Context) {
	StopOpenAIImagesJSONKeepaliveCommitted(c)
	if !c.Writer.Written() {
		c.Header("X-Sub2-Retry-Status", "exhausted")
	}
	c.Set(imageRetryExhaustedKey, true)
}

// OpenAIImagesErrorMetadata preserves the original JSON financial condition.
// The stop-only marker can also travel on committed JSON or SSE responses.
// The legacy provider failure keeps its established settlement envelope.
func OpenAIImagesErrorMetadata(c *gin.Context, status int, errType, code string, stream bool) gin.H {
	var metadata gin.H
	if !stream {
		metadata = ImageRateLimitRejectionMetadata(c, status, errType)
	}
	if code != "image_provider_error" && c != nil && c.Writer.Written() && c.GetBool(imageRetryExhaustedKey) {
		if metadata == nil {
			metadata = gin.H{}
		}
		metadata["kkai_image_retry_status"] = "exhausted"
	}
	return metadata
}

// An HTTP response must contain exactly one error envelope, without task IDs,
// partial results or other contradictory top-level fields. In-band JSON
// errors must identify the same limit explicitly.
func explicitImageRateLimit(status int, body []byte) bool {
	if status != http.StatusTooManyRequests && status != http.StatusOK || !utf8.Valid(body) ||
		!gjson.ValidBytes(body) || !readUniqueImageFailureJSON(json.NewDecoder(bytes.NewReader(body))) {
		return false
	}
	fields := gjson.ParseBytes(body).Map()
	errObj := fields["error"]
	if len(fields) != 1 || !errObj.IsObject() {
		return false
	}
	for name, field := range errObj.Map() {
		switch name {
		case "type", "code", "message":
		case "param":
			if field.Type != gjson.String && field.Type != gjson.Null {
				return false
			}
		default:
			return false
		}
	}
	t, msg, code := errObj.Get("type"), errObj.Get("message"), errObj.Get("code")
	if t.Type != gjson.String || msg.Type != gjson.String || strings.TrimSpace(msg.Str) == "" {
		return false
	}
	if code.Exists() && code.Type != gjson.Null && code.Type != gjson.String {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(code.Str)) {
	case "", "rate_limit_exceeded", "rate_limit_error", "rate_limited", "resource_exhausted", "image_rate_limit", "usage_limit_reached":
	default:
		return false
	}
	switch strings.ToLower(strings.TrimSpace(t.Str)) {
	case "rate_limit_error", "rate_limit_exceeded", "rate_limited", "resource_exhausted", "usage_limit_reached":
		return true
	case "invalid_request_error", "upstream_error", "api_error":
		return strings.TrimSpace(code.Str) != ""
	}
	return false
}

// Only the image service's pre-dispatch errors prove that generation did not start.
func webImageAdmissionRejection(status int, body []byte) bool {
	var expectedCode string
	switch status {
	case http.StatusBadRequest:
		expectedCode = "invalid_request"
	case http.StatusRequestEntityTooLarge:
		expectedCode = "image_upload_too_large"
	case http.StatusTooManyRequests:
		expectedCode = "server_busy"
	default:
		return false
	}
	if !utf8.Valid(body) || !gjson.ValidBytes(body) || !readUniqueImageFailureJSON(json.NewDecoder(bytes.NewReader(body))) {
		return false
	}
	fields := gjson.ParseBytes(body).Map()
	errObj := fields["error"]
	if len(fields) != 1 || !errObj.IsObject() {
		return false
	}
	for name, field := range errObj.Map() {
		switch name {
		case "type", "code", "message":
			if field.Type != gjson.String {
				return false
			}
		case "param":
			if field.Type != gjson.Null && (status != http.StatusBadRequest || field.Type != gjson.String) {
				return false
			}
		default:
			return false
		}
	}
	return errObj.Get("type").Str == "invalid_request_error" && errObj.Get("code").Str == expectedCode &&
		strings.TrimSpace(errObj.Get("message").Str) != ""
}

// The private image service only emits these documented validation fields.
// Unknown provider field values must not be copied into the public error.
func webImageValidationParam(body []byte) string {
	switch param := gjson.GetBytes(body, "error.param").Str; param {
	case "model", "prompt", "n", "size", "quality", "response_format", "stream", "output_format", "upscale",
		"frame_count", "frame_duration_ms", "user", "image", "image[]", "reference_images", "background",
		"moderation", "input_fidelity", "mask", "markup", "output_compression", "partial_images", "style":
		return param
	}
	return ""
}

// These errors describe a submitted turn. They never certify an admission
// rejection or allow the gateway to replay the request on another account.
func webImageResultError(status int, body []byte) *OpenAIImagesUpstreamError {
	if status != http.StatusBadRequest && status != http.StatusUnprocessableEntity && status != http.StatusBadGateway {
		return nil
	}
	if !utf8.Valid(body) || !gjson.ValidBytes(body) || !readUniqueImageFailureJSON(json.NewDecoder(bytes.NewReader(body))) {
		return nil
	}
	fields := gjson.ParseBytes(body).Map()
	result := fields["error"]
	if len(fields) != 1 || !result.IsObject() ||
		result.Get("message").Type != gjson.String || strings.TrimSpace(result.Get("message").Str) == "" {
		return nil
	}
	code, kind, param := result.Get("code").Str, result.Get("type").Str, result.Get("param")
	expectedFields := 4
	if code == "image_upstream_quota_exhausted" && !param.Exists() {
		expectedFields = 3
	}
	if len(result.Map()) != expectedFields {
		return nil
	}
	err := &OpenAIImagesUpstreamError{StatusCode: status, ErrorType: kind, Code: code}
	if status == http.StatusBadRequest && code == "content_policy_violation" &&
		kind == "invalid_request_error" && param.Exists() && param.Type == gjson.Null {
		err.Message = "The image request was blocked by upstream content policy."
		return err
	}
	if status == http.StatusUnprocessableEntity && code == "image_local_file_required" &&
		kind == "invalid_request_error" && param.Str == "prompt" {
		err.Param = "prompt"
		err.Message = "The upstream needs a local file or project to fulfill the prompt. Describe the image directly, upload a reference image through /v1/images/edits, or run the local project and save its output on your device."
		return err
	}
	if status != http.StatusBadGateway || kind != "server_error" || param.Type != gjson.Null ||
		(!param.Exists() && code != "image_upstream_quota_exhausted") {
		return nil
	}
	switch code {
	case "image_text_only":
		err.Message = "The upstream replied with text and returned no image. Describe the desired image directly and include any required visual references."
	case "image_result_missing":
		err.Message = "The upstream signaled an image result or tool activity, but no image was available to return."
	case "image_request_timeout":
		err.Message = "The image provider did not return a result before the deadline."
	case "image_upstream_quota_exhausted":
		err.Message = "The upstream account reported insufficient image generation quota."
	default:
		return nil
	}
	return err
}

// Keep the original bounded diagnostic preview even on read failure, but only
// certify an OAuth admission rejection after the entire HTTP body was read.
func (s *OpenAIGatewayService) readImageAdmissionError(req *http.Request, resp *http.Response, parsed *OpenAIImagesRequest, pluginBound bool) ([]byte, bool) {
	if resp == nil || resp.Body == nil {
		return nil, false
	}
	limit := openAIUpstreamErrorBodyReadLimitForConfig(s.cfg)
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if int64(len(body)) > limit {
		return body[:limit], false
	}
	if err == nil && resp.StatusCode == http.StatusTooManyRequests && explicitImageRateLimit(resp.StatusCode, body) {
		if !pluginBound && trustedOpenAIImageHTTPResponse(req, resp, true) {
			parsed.rejectionEvidence.notSubmitted(true)
		} else {
			parsed.rejectionEvidence.rejected(true)
		}
	}
	return body, err == nil
}

// explicitCodexImageEndpointRejection requires an endpoint-scoped rejection,
// with no task or partial-result fields that could indicate dispatch.
func explicitCodexImageEndpointRejection(status int, body []byte) bool {
	if (status != http.StatusNotFound && status != http.StatusMethodNotAllowed) ||
		!utf8.Valid(body) || !gjson.ValidBytes(body) ||
		!readUniqueImageFailureJSON(json.NewDecoder(bytes.NewReader(body))) {
		return false
	}
	fields := gjson.ParseBytes(body).Map()
	upstreamErr := fields["error"]
	if len(fields) != 1 || !upstreamErr.IsObject() {
		return false
	}
	for field := range upstreamErr.Map() {
		switch field {
		case "type", "code", "message", "param":
		default:
			return false
		}
	}
	switch upstreamErr.Get("code").Str {
	case "unsupported_endpoint", "endpoint_not_found", "method_not_allowed":
		return true
	case "":
		message := strings.ToLower(strings.TrimSpace(upstreamErr.Get("message").Str))
		return message == "edits endpoint retired" || (status == http.StatusMethodNotAllowed && message == "method not allowed")
	default:
		return false
	}
}

// ImageRateLimitRejectionMetadata only certifies actual rate-limit decisions. A rule
// remapping a different provider error to HTTP 429 cannot manufacture proof.
func ImageRateLimitRejectionMetadata(c *gin.Context, status int, errType string) gin.H {
	if c == nil || status != http.StatusTooManyRequests {
		return nil
	}
	value, _ := c.Get(imageRejectionEvidenceKey)
	evidence, _ := value.(*imageRejectionEvidence)
	if evidence == nil || evidence.outstanding != 0 ||
		(evidence.possiblySubmitted > 0 && imageRequestRequiresAdmissionProof(c)) ||
		(errType != "rate_limit_error" && !evidence.lastRateLimited) {
		return nil
	}
	return gin.H{"kkai_image_outcome": "rejected", "kkai_image_reason": "rate_limit"}
}

// openAIImagesDefinitiveFailure only recognizes a complete, generic provider
// failure. The caller must separately prove the first body read completed and
// that no earlier dispatched attempt has an unproven outcome.
func openAIImagesDefinitiveFailure(body []byte) bool {
	if !utf8.Valid(body) || !gjson.ValidBytes(body) || !gjson.ParseBytes(body).IsObject() ||
		!readUniqueImageFailureJSON(json.NewDecoder(bytes.NewReader(body))) || extractOpenAIImageCountFromJSONBytes(body) != 0 {
		return false
	}
	errorObject := gjson.GetBytes(body, "error")
	errorType, message := errorObject.Get("type"), errorObject.Get("message")
	if !errorObject.IsObject() || errorType.Type != gjson.String || message.Type != gjson.String ||
		strings.TrimSpace(errorType.Str) == "" || strings.TrimSpace(message.Str) == "" {
		return false
	}
	// Dedicated policy, authentication, capacity and balance semantics win.
	return openAIImagesSSEErrorStatus(errorType.Str, errorObject.Get("code").String()) == 502 &&
		!isOpenAIImagesContentPolicyRefusal(errorType.Str+" "+errorObject.Get("code").String()) &&
		!isOpenAIImagesInsufficientBalance(body) &&
		!isOpenAIRequestScopedCapacityShed(message.Str, body) &&
		!isOpenAIUpstreamAccessStateError(message.Str, body)
}

// Duplicate JSON fields have different first/last-value behavior across
// parsers. None may be used to certify a financially terminal image failure.
func readUniqueImageFailureJSON(decoder *json.Decoder) bool {
	token, err := decoder.Token()
	if err != nil {
		return false
	}
	switch token {
	case json.Delim('{'):
		seen := make(map[string]bool)
		for decoder.More() {
			key, err := decoder.Token()
			name, ok := key.(string)
			if err != nil || !ok || seen[name] {
				return false
			}
			seen[name] = true
			if !readUniqueImageFailureJSON(decoder) {
				return false
			}
		}
		_, err = decoder.Token()
	case json.Delim('['):
		for decoder.More() {
			if !readUniqueImageFailureJSON(decoder) {
				return false
			}
		}
		_, err = decoder.Token()
	}
	return err == nil
}

// SanitizeOpenAIImagesFailureMessage bounds messages selected by the final
// error rule. Exact active credentials are removed earlier, in the service
// that owns them; this function does not claim to recognize arbitrary secrets.
func SanitizeOpenAIImagesFailureMessage(message string) string {
	return sanitizeOpenAIImagesFailureMessage(message)
}

func safeOpenAIImagesFailureIdentifier(value string, sensitiveValues ...string) string {
	if imageFailureIdentifier.MatchString(value) && sanitizeOpenAIImagesFailureMessage(value, sensitiveValues...) == value {
		return value
	}
	return ""
}

func stripUnprovenImageFailureCode(body []byte) ([]byte, bool) {
	if !gjson.ValidBytes(body) {
		return body, false
	}
	changed := false
	if !readUniqueImageFailureJSON(json.NewDecoder(bytes.NewReader(body))) {
		// Resolve ambiguous duplicate fields once before removing the reserved
		// code. UseNumber preserves numeric output/usage values while doing so.
		decoder := json.NewDecoder(bytes.NewReader(body))
		decoder.UseNumber()
		var payload any
		if decoder.Decode(&payload) != nil {
			return []byte(`{"type":"error","error":{"type":"upstream_error","message":"Invalid image provider response"}}`), true
		}
		canonical, err := json.Marshal(payload)
		if err != nil {
			return []byte(`{"type":"error","error":{"type":"upstream_error","message":"Invalid image provider response"}}`), true
		}
		body = canonical
		changed = true
	}
	for _, prefix := range []string{"error.metadata.", "response.error.metadata.", "metadata."} {
		for _, field := range []string{"kkai_image_outcome", "kkai_image_reason", "kkai_image_retry_status"} {
			path := prefix + field
			if gjson.GetBytes(body, path).Exists() {
				body, _ = sjson.DeleteBytes(body, path)
				changed = true
			}
		}
	}
	for _, path := range []string{"error.code", "response.error.code", "code"} {
		if strings.EqualFold(strings.TrimSpace(gjson.GetBytes(body, path).String()), "image_provider_error") {
			body, _ = sjson.DeleteBytes(body, path)
			changed = true
		}
	}
	return body, changed
}

func sanitizeOpenAIImagesFailureMessage(message string, sensitiveValues ...string) string {
	if len(message) > 64<<10 || !utf8.ValidString(message) {
		return "Image provider returned an error"
	}
	// Normalize before matching: dropping controls afterwards could reassemble
	// a split credential label or URL that escaped the checks.
	message = strings.Map(func(r rune) rune {
		if unicode.IsSpace(r) {
			return ' '
		}
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			return -1
		}
		return r
	}, message)
	message = strings.ReplaceAll(message, `\/`, "/")
	trimmed := strings.TrimSpace(message)
	if (json.Valid([]byte(trimmed)) && (strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "["))) || imageFailureMarkup.MatchString(trimmed) {
		return "Image provider returned an error"
	}
	for _, value := range sensitiveValues {
		if value == "" {
			continue
		}
		message = strings.ReplaceAll(message, value, "[redacted]")
		if address, err := url.Parse(value); err == nil && address.Hostname() != "" {
			message = strings.ReplaceAll(message, address.Hostname(), "[redacted address]")
		}
		encoded, err := json.Marshal(value)
		if err == nil && len(encoded) > 2 {
			message = strings.ReplaceAll(message, string(encoded[1:len(encoded)-1]), "[redacted]")
		}
	}
	message = sanitizeUpstreamErrorMessage(message)
	message = imageFailureAuthorization.ReplaceAllString(message, "[redacted authorization]")
	message = imageFailureAuthScheme.ReplaceAllString(message, "[redacted authorization]")
	message = imageFailureCredential.ReplaceAllString(message, "[redacted credential]")
	message = imageFailureAPIKey.ReplaceAllString(message, "[redacted credential]")
	message = imageFailureURL.ReplaceAllString(message, "[redacted URL]")
	message = imageFailureIP.ReplaceAllString(message, "[redacted address]")
	message = strings.TrimSpace(message)
	if len(message) > openAIImagesFailureMessageMaxBytes {
		message = message[:openAIImagesFailureMessageMaxBytes]
		for !utf8.ValidString(message) {
			message = message[:len(message)-1]
		}
	}
	if message == "" {
		return "Image provider returned an error"
	}
	return message
}
