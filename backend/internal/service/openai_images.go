package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/Wei-Shaw/sub2api/internal/util/responseheaders"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/imroc/req/v3"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
	"go.uber.org/zap"
)

const (
	openAIImagesGenerationsEndpoint = "/v1/images/generations"
	openAIImagesEditsEndpoint       = "/v1/images/edits"

	openAIImagesGenerationsURL = "https://api.openai.com/v1/images/generations"
	openAIImagesEditsURL       = "https://api.openai.com/v1/images/edits"

	openAIChatGPTStartURL                  = "https://chatgpt.com/"
	openAIChatGPTFilesURL                  = "https://chatgpt.com/backend-api/files"
	openAIImageBackendUserAgent            = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
	openAIImageMaxDownloadBytes            = 20 << 20 // 20MB per image download
	openAIImageMaxUploadPartSize           = 50 << 20 // OpenAI's documented per-image limit for GPT image edits
	openAIImagesMaxN                       = 4
	openAIImagesResponsesMainModel         = "gpt-5.6-luna"
	openAIImagesVerbatimPromptInstructions = "When invoking the image_generation tool, use the user's image prompt verbatim. Do not rewrite, expand, summarize, embellish, translate, normalize punctuation, or add or remove visual details or constraints. Preserve the original language, wording, capitalization, quotes, and punctuation exactly."
)

// openAIImagesResponsesMainModelValue selects the Responses driver independently
// of the image_generation tool model. An environment override lets operators
// recover from upstream model retirement without rebuilding the gateway.
func openAIImagesResponsesMainModelValue() string {
	if model := strings.TrimSpace(os.Getenv("SUB2API_IMAGES_MAIN_MODEL")); model != "" {
		return model
	}
	return openAIImagesResponsesMainModel
}

type OpenAIImagesCapability string

const (
	OpenAIImagesCapabilityBasic  OpenAIImagesCapability = "images-basic"
	OpenAIImagesCapabilityNative OpenAIImagesCapability = "images-native"
	// Compatible provider models require the API-key Images passthrough path.
	OpenAIImagesCapabilityAPIKey OpenAIImagesCapability = "images-apikey"
)

type OpenAIImagesUpload struct {
	FieldName   string
	FileName    string
	ContentType string
	Data        []byte
	Width       int
	Height      int
}

type OpenAIImagesRequest struct {
	Endpoint           string
	ContentType        string
	Multipart          bool
	Model              string
	ExplicitModel      bool
	Prompt             string
	Stream             bool
	N                  int
	Size               string
	ExplicitSize       bool
	SizeTier           string
	ResponseFormat     string
	Quality            string
	Complexity         string
	Background         string
	OutputFormat       string
	Moderation         string
	InputFidelity      string
	Style              string
	OutputCompression  *int
	PartialImages      *int
	FrameCount         *int
	FrameDurationMS    *int
	SVG                *OpenAIImagesSVGOptions
	HasMask            bool
	HasNativeOptions   bool
	RequiredCapability OpenAIImagesCapability
	InputImageURLs     []string
	MaskImageURL       string
	Uploads            []OpenAIImagesUpload
	MaskUpload         *OpenAIImagesUpload
	MarkupImageURL     string
	MarkupUpload       *OpenAIImagesUpload
	Body               []byte
	bodyHash           string
	// Sticky across account attempts; OAuth/SSE do not supply this protocol's
	// terminal proof. Never infer a safe replay from this flag.
	hasUnprovenOutcome bool
	rejectionEvidence  *imageRejectionEvidence
}

// Keep SVG author options separate from the image model and its complexity.
type OpenAIImagesSVGOptions struct {
	Model     string `json:"model"`
	Reasoning *struct {
		Effort string `json:"effort,omitempty"`
	} `json:"reasoning,omitempty"`
}

// EffectiveStream reports the downstream response mode. Multi-image requests
// are buffered into one JSON response regardless of the selected account type.
func (r *OpenAIImagesRequest) EffectiveStream() bool {
	return r != nil && r.Stream && r.N == 1
}

func (r *OpenAIImagesRequest) ModerationBody() []byte {
	if r == nil {
		return nil
	}
	payload := map[string]any{}
	if prompt := strings.TrimSpace(r.Prompt); prompt != "" {
		payload["prompt"] = prompt
	}
	images := r.moderationImages()
	if len(images) > 0 {
		payload["images"] = images
	}
	if len(payload) == 0 {
		return nil
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil
	}
	return body
}

func (r *OpenAIImagesRequest) moderationImages() []map[string]string {
	if r == nil {
		return nil
	}
	images := make([]map[string]string, 0, len(r.InputImageURLs)+len(r.Uploads)+1)
	for _, imageURL := range r.InputImageURLs {
		imageURL = strings.TrimSpace(imageURL)
		if imageURL != "" {
			images = append(images, map[string]string{"image_url": imageURL})
		}
	}
	for _, upload := range r.Uploads {
		if dataURL := upload.ModerationDataURL(); dataURL != "" {
			images = append(images, map[string]string{"image_url": dataURL})
		}
	}
	if maskURL := strings.TrimSpace(r.MaskImageURL); maskURL != "" {
		images = append(images, map[string]string{"image_url": maskURL})
	}
	if r.MaskUpload != nil {
		if dataURL := r.MaskUpload.ModerationDataURL(); dataURL != "" {
			images = append(images, map[string]string{"image_url": dataURL})
		}
	}
	if markupURL := strings.TrimSpace(r.MarkupImageURL); markupURL != "" {
		images = append(images, map[string]string{"image_url": markupURL})
	}
	if r.MarkupUpload != nil {
		if dataURL := r.MarkupUpload.ModerationDataURL(); dataURL != "" {
			images = append(images, map[string]string{"image_url": dataURL})
		}
	}
	return images
}

func (u OpenAIImagesUpload) ModerationDataURL() string {
	if len(u.Data) == 0 {
		return ""
	}
	contentType := strings.TrimSpace(u.ContentType)
	if contentType == "" {
		contentType = http.DetectContentType(u.Data)
	}
	if !strings.HasPrefix(strings.ToLower(contentType), "image/") {
		return ""
	}
	return fmt.Sprintf("data:%s;base64,%s", contentType, base64.StdEncoding.EncodeToString(u.Data))
}

func (r *OpenAIImagesRequest) IsEdits() bool {
	return r != nil && r.Endpoint == openAIImagesEditsEndpoint
}

func (r *OpenAIImagesRequest) HasImageInputs() bool {
	return r != nil && (len(r.InputImageURLs) > 0 ||
		len(r.Uploads) > 0 ||
		strings.TrimSpace(r.MaskImageURL) != "" ||
		r.MaskUpload != nil ||
		strings.TrimSpace(r.MarkupImageURL) != "" ||
		r.MarkupUpload != nil)
}

func (r *OpenAIImagesRequest) StickySessionSeed() string {
	if r == nil {
		return ""
	}
	parts := []string{
		"openai-images",
		strings.TrimSpace(r.Endpoint),
		strings.TrimSpace(r.Model),
		strings.TrimSpace(r.Size),
		strings.TrimSpace(r.Prompt),
	}
	seed := strings.Join(parts, "|")
	if strings.TrimSpace(r.Prompt) == "" && r.bodyHash != "" {
		seed += "|body=" + r.bodyHash
	}
	return seed
}

func (s *OpenAIGatewayService) ParseOpenAIImagesRequest(c *gin.Context, body []byte) (*OpenAIImagesRequest, error) {
	if c == nil || c.Request == nil {
		return nil, fmt.Errorf("missing request context")
	}
	endpoint := normalizeOpenAIImagesEndpointPath(c.Request.URL.Path)
	if endpoint == "" {
		return nil, fmt.Errorf("unsupported images endpoint")
	}

	contentType := strings.TrimSpace(c.GetHeader("Content-Type"))
	req := &OpenAIImagesRequest{
		Endpoint:    endpoint,
		ContentType: contentType,
		N:           1,
		Body:        body,
	}
	if len(body) > 0 {
		sum := sha256.Sum256(body)
		req.bodyHash = hex.EncodeToString(sum[:8])
	}

	mediaType, _, err := mime.ParseMediaType(contentType)
	if err == nil && strings.EqualFold(mediaType, "multipart/form-data") {
		req.Multipart = true
		if parseErr := parseOpenAIImagesMultipartRequest(body, contentType, req); parseErr != nil {
			return nil, parseErr
		}
	} else {
		if len(body) == 0 {
			return nil, fmt.Errorf("request body is empty")
		}
		if !gjson.ValidBytes(body) {
			return nil, fmt.Errorf("failed to parse request body")
		}
		if parseErr := parseOpenAIImagesJSONRequest(body, req); parseErr != nil {
			return nil, parseErr
		}
	}

	applyOpenAIImagesDefaults(req)
	// Composite middleware preserves multipart bodies, including their public
	// alias. Validate and forward the resolved model without altering uploads.
	if platform, _ := ResolvedTargetPlatformFromContext(c.Request.Context()); platform == PlatformOpenAI {
		if model, ok := ResolvedUpstreamModelFromContext(c.Request.Context()); ok {
			req.Model = model
		}
	}
	if err := validateCompatibleImagesModel(req.Model); err != nil {
		return nil, err
	}
	req.SizeTier = normalizeOpenAIImageSizeTier(req.Size)
	req.RequiredCapability = classifyOpenAIImagesCapability(req)
	return req, nil
}

func parseOpenAIImagesJSONRequest(body []byte, req *OpenAIImagesRequest) error {
	if modelResult := gjson.GetBytes(body, "model"); modelResult.Exists() {
		req.Model = strings.TrimSpace(modelResult.String())
		req.ExplicitModel = req.Model != ""
	}
	req.Prompt = strings.TrimSpace(gjson.GetBytes(body, "prompt").String())

	if streamResult := gjson.GetBytes(body, "stream"); streamResult.Exists() {
		if streamResult.Type != gjson.True && streamResult.Type != gjson.False {
			return fmt.Errorf("invalid stream field type")
		}
		req.Stream = streamResult.Bool()
	}

	if nResult := gjson.GetBytes(body, "n"); nResult.Exists() {
		if nResult.Type != gjson.Number {
			return fmt.Errorf("invalid n field type")
		}
		n, err := strconv.Atoi(nResult.Raw)
		if err != nil || n < 1 || n > openAIImagesMaxN {
			return fmt.Errorf("n must be an integer between 1 and %d", openAIImagesMaxN)
		}
		req.N = n
	}

	if sizeResult := gjson.GetBytes(body, "size"); sizeResult.Exists() {
		req.Size = strings.TrimSpace(sizeResult.String())
		req.ExplicitSize = req.Size != ""
	}
	req.ResponseFormat = strings.ToLower(strings.TrimSpace(gjson.GetBytes(body, "response_format").String()))
	req.Quality = strings.TrimSpace(gjson.GetBytes(body, "quality").String())
	req.Complexity = strings.TrimSpace(gjson.GetBytes(body, "complexity").String())
	req.Background = strings.TrimSpace(gjson.GetBytes(body, "background").String())
	req.OutputFormat = strings.TrimSpace(gjson.GetBytes(body, "output_format").String())
	req.Moderation = strings.TrimSpace(gjson.GetBytes(body, "moderation").String())
	req.InputFidelity = strings.TrimSpace(gjson.GetBytes(body, "input_fidelity").String())
	req.Style = strings.TrimSpace(gjson.GetBytes(body, "style").String())
	if outputCompression := gjson.GetBytes(body, "output_compression"); outputCompression.Exists() {
		if outputCompression.Type != gjson.Number {
			return fmt.Errorf("invalid output_compression field type")
		}
		v := int(outputCompression.Int())
		req.OutputCompression = &v
	}
	if partialImages := gjson.GetBytes(body, "partial_images"); partialImages.Exists() {
		if partialImages.Type != gjson.Number {
			return fmt.Errorf("invalid partial_images field type")
		}
		v := int(partialImages.Int())
		req.PartialImages = &v
	}
	for _, field := range []struct {
		name string
		dest any
	}{
		{"frame_count", &req.FrameCount},
		{"frame_duration_ms", &req.FrameDurationMS},
		{"svg", &req.SVG},
	} {
		if value := gjson.GetBytes(body, field.name); value.Exists() {
			if err := json.Unmarshal([]byte(value.Raw), field.dest); err != nil {
				return fmt.Errorf("invalid %s field: %w", field.name, err)
			}
		}
	}
	hasExplicitImagesField := false
	if images := gjson.GetBytes(body, "images"); images.Exists() && images.Type != gjson.Null {
		hasExplicitImagesField = true
		if !images.IsArray() {
			return fmt.Errorf("invalid images field type")
		}
		for _, item := range images.Array() {
			imageURL, err := extractOpenAIImagesJSONInputURL(item, "images[]")
			if err != nil {
				return err
			}
			if imageURL != "" {
				req.InputImageURLs = append(req.InputImageURLs, imageURL)
			}
		}
	}
	if singleImage := gjson.GetBytes(body, "image"); singleImage.Exists() && singleImage.Type != gjson.Null {
		hasExplicitImagesField = true
		switch {
		case singleImage.IsArray():
			for _, item := range singleImage.Array() {
				imageURL, err := extractOpenAIImagesJSONInputURL(item, "image[]")
				if err != nil {
					return err
				}
				if imageURL != "" {
					req.InputImageURLs = append(req.InputImageURLs, imageURL)
				}
			}
		default:
			imageURL, err := extractOpenAIImagesJSONInputURL(singleImage, "image")
			if err != nil {
				return err
			}
			if imageURL != "" {
				req.InputImageURLs = append(req.InputImageURLs, imageURL)
			}
		}
	}
	if mask := gjson.GetBytes(body, "mask"); mask.Exists() && mask.Type != gjson.Null {
		maskImageURL, err := extractOpenAIImagesJSONInputURL(mask, "mask")
		if err != nil {
			return err
		}
		if maskImageURL != "" {
			req.MaskImageURL = maskImageURL
			req.HasMask = true
		}
	}
	if markup := gjson.GetBytes(body, "markup"); markup.Exists() && markup.Type != gjson.Null {
		if !markup.IsObject() {
			return fmt.Errorf("invalid markup field type")
		}
		if markup.Get("file_id").Exists() {
			return fmt.Errorf("markup.file_id is not supported (use markup.image_url instead)")
		}
		req.MarkupImageURL = strings.TrimSpace(markup.Get("image_url").String())
		if req.MarkupImageURL == "" {
			req.MarkupImageURL = strings.TrimSpace(markup.Get("url").String())
		}
		if req.MarkupImageURL == "" {
			return fmt.Errorf("markup.image_url is required")
		}
	}
	if (req.IsEdits() || hasExplicitImagesField || req.MaskImageURL != "" || req.MarkupImageURL != "") && len(req.InputImageURLs) == 0 {
		if req.IsEdits() {
			return fmt.Errorf("images[].image_url is required for JSON image edits. For providers that use file uploads, send multipart/form-data with a reference file in image or image[]")
		}
		return fmt.Errorf("images[].image_url is required")
	}
	req.HasNativeOptions = hasOpenAINativeImageOptions(func(path string) bool {
		v := gjson.GetBytes(body, path)
		return v.Exists() && v.Type != gjson.Null
	})
	return nil
}

func extractOpenAIImagesJSONInputURL(value gjson.Result, field string) (string, error) {
	if !value.Exists() || value.Type == gjson.Null {
		return "", nil
	}
	if value.Type == gjson.String {
		trimmed := strings.TrimSpace(value.String())
		if trimmed == "" {
			return "", fmt.Errorf("%s.image_url is required", field)
		}
		return trimmed, nil
	}
	if !value.IsObject() {
		return "", fmt.Errorf("invalid %s field type", field)
	}
	if value.Get("file_id").Exists() {
		return "", fmt.Errorf("%s.file_id is not supported (use %s.image_url instead)", field, field)
	}
	if imageURL := strings.TrimSpace(value.Get("image_url").String()); imageURL != "" {
		return imageURL, nil
	}
	if imageURL := strings.TrimSpace(value.Get("url").String()); imageURL != "" {
		return imageURL, nil
	}
	return "", fmt.Errorf("%s.image_url is required", field)
}

func parseOpenAIImagesMultipartRequest(body []byte, contentType string, req *OpenAIImagesRequest) error {
	_, params, err := mime.ParseMediaType(contentType)
	if err != nil {
		return fmt.Errorf("invalid multipart content-type: %w", err)
	}
	boundary := strings.TrimSpace(params["boundary"])
	if boundary == "" {
		return fmt.Errorf("multipart boundary is required")
	}

	reader := multipart.NewReader(bytes.NewReader(body), boundary)
	for {
		part, err := reader.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("read multipart body: %w", err)
		}
		name := strings.TrimSpace(part.FormName())
		if name == "" {
			_ = part.Close()
			continue
		}

		// Read one byte past the limit so an oversized part is rejected instead of
		// being cut short and forwarded upstream as a corrupt image.
		data, err := io.ReadAll(io.LimitReader(part, openAIImageMaxUploadPartSize+1))
		_ = part.Close()
		if err != nil {
			return fmt.Errorf("read multipart field %s: %w", name, err)
		}
		if len(data) > openAIImageMaxUploadPartSize {
			return fmt.Errorf("multipart field %q exceeds the %d MB per-part limit", name, openAIImageMaxUploadPartSize>>20)
		}

		fileName := strings.TrimSpace(part.FileName())
		if fileName != "" {
			partContentType := strings.TrimSpace(part.Header.Get("Content-Type"))
			if (name == "mask" || name == "markup") && len(data) > 0 {
				width, height := parseOpenAIImageDimensions(part.Header)
				upload := OpenAIImagesUpload{
					FieldName:   name,
					FileName:    fileName,
					ContentType: partContentType,
					Data:        data,
					Width:       width,
					Height:      height,
				}
				if name == "mask" {
					req.HasMask = true
					req.MaskUpload = &upload
				} else {
					req.HasNativeOptions = true
					req.MarkupUpload = &upload
				}
			}
			if name == "image" || strings.HasPrefix(name, "image[") {
				width, height := parseOpenAIImageDimensions(part.Header)
				req.Uploads = append(req.Uploads, OpenAIImagesUpload{
					FieldName:   name,
					FileName:    fileName,
					ContentType: partContentType,
					Data:        data,
					Width:       width,
					Height:      height,
				})
			}
			continue
		}

		value := strings.TrimSpace(string(data))
		switch name {
		case "model":
			req.Model = value
			req.ExplicitModel = value != ""
		case "prompt":
			req.Prompt = value
		case "size":
			req.Size = value
			req.ExplicitSize = value != ""
		case "response_format":
			req.ResponseFormat = strings.ToLower(value)
		case "stream":
			parsed, err := strconv.ParseBool(value)
			if err != nil {
				return fmt.Errorf("invalid stream field value")
			}
			req.Stream = parsed
		case "n":
			n, err := strconv.Atoi(value)
			if err != nil || n < 1 || n > openAIImagesMaxN {
				return fmt.Errorf("n must be an integer between 1 and %d", openAIImagesMaxN)
			}
			req.N = n
		case "quality":
			req.Quality = value
			req.HasNativeOptions = true
		case "complexity":
			req.Complexity = value
			req.HasNativeOptions = true
		case "background":
			req.Background = value
			req.HasNativeOptions = true
		case "output_format":
			req.OutputFormat = value
			req.HasNativeOptions = true
		case "moderation":
			req.Moderation = value
			req.HasNativeOptions = true
		case "input_fidelity":
			req.InputFidelity = value
			req.HasNativeOptions = true
		case "style":
			req.Style = value
			req.HasNativeOptions = true
		case "output_compression":
			n, err := strconv.Atoi(value)
			if err != nil {
				return fmt.Errorf("invalid output_compression field value")
			}
			req.OutputCompression = &n
			req.HasNativeOptions = true
		case "partial_images":
			n, err := strconv.Atoi(value)
			if err != nil {
				return fmt.Errorf("invalid partial_images field value")
			}
			req.PartialImages = &n
			req.HasNativeOptions = true
		case "frame_count", "frame_duration_ms":
			n, err := strconv.Atoi(value)
			if err != nil {
				return fmt.Errorf("invalid %s field value", name)
			}
			if name == "frame_count" {
				req.FrameCount = &n
			} else {
				req.FrameDurationMS = &n
			}
			req.HasNativeOptions = true
		case "svg":
			if err := json.Unmarshal(data, &req.SVG); err != nil {
				return fmt.Errorf("invalid svg field: %w", err)
			}
			req.HasNativeOptions = true
		default:
			if isOpenAINativeImageOption(name) && value != "" {
				req.HasNativeOptions = true
			}
		}
	}

	if len(req.Uploads) == 0 && (req.IsEdits() || req.MaskUpload != nil || req.MarkupUpload != nil) {
		return fmt.Errorf("image file is required")
	}
	return nil
}

func parseOpenAIImageDimensions(_ textproto.MIMEHeader) (int, int) {
	return 0, 0
}

func applyOpenAIImagesDefaults(req *OpenAIImagesRequest) {
	if req == nil {
		return
	}
	if req.N <= 0 {
		req.N = 1
	}
	if strings.TrimSpace(req.Model) != "" {
		req.Model = strings.TrimSpace(req.Model)
		return
	}
	req.Model = "gpt-image-2"
}

func isOpenAIImageGenerationModel(model string) bool {
	return IsGPTImageGenerationModel(model) || isGrokImageGenerationModel(model)
}

// IsGPTImageGenerationModel identifies the GPT native image-generation model family.
func IsGPTImageGenerationModel(model string) bool {
	model = strings.ToLower(strings.TrimSpace(model))
	return strings.HasPrefix(model, "gpt-image-")
}

func isGrokImageGenerationModel(model string) bool {
	model = strings.ToLower(strings.TrimSpace(model))
	return model == "grok-imagine" ||
		model == "grok-imagine-edit" ||
		strings.HasPrefix(model, "grok-imagine-image")
}

func validateOpenAIImagesModel(model string) error {
	model = strings.TrimSpace(model)
	if isOpenAIImageGenerationModel(model) {
		return nil
	}
	if model == "" {
		return fmt.Errorf("images endpoint requires an image model")
	}
	return fmt.Errorf("images endpoint requires an image model, got %q", model)
}

// Keep this separate from isOpenAIImageGenerationModel: that predicate also
// drives native Responses tool conversion, pricing and rate-limit policy.
func isGeminiCompatibleImageModel(model string) bool {
	model = strings.ToLower(strings.TrimSpace(model))
	return strings.HasPrefix(model, "gemini-") &&
		(strings.HasSuffix(model, "-image") || strings.Contains(model, "-image-"))
}

func validateCompatibleImagesModel(model string) error {
	if isGeminiCompatibleImageModel(model) {
		return nil
	}
	return validateOpenAIImagesModel(model)
}

// RequiredCapabilityForModel also applies the API-key-only fence when channel
// mapping introduces a compatible provider model after request parsing.
func (req *OpenAIImagesRequest) RequiredCapabilityForModel(model string) OpenAIImagesCapability {
	if isGeminiCompatibleImageModel(model) {
		return OpenAIImagesCapabilityAPIKey
	}
	return req.RequiredCapability
}

func normalizeOpenAIImagesEndpointPath(path string) string {
	trimmed := strings.TrimSpace(path)
	switch {
	case strings.Contains(trimmed, "/images/generations"):
		return openAIImagesGenerationsEndpoint
	case strings.Contains(trimmed, "/images/edits"):
		return openAIImagesEditsEndpoint
	default:
		return ""
	}
}

func classifyOpenAIImagesCapability(req *OpenAIImagesRequest) OpenAIImagesCapability {
	if req == nil {
		return OpenAIImagesCapabilityNative
	}
	if isGeminiCompatibleImageModel(req.Model) {
		return OpenAIImagesCapabilityAPIKey
	}
	if req.ExplicitModel || req.ExplicitSize {
		return OpenAIImagesCapabilityNative
	}
	model := strings.ToLower(strings.TrimSpace(req.Model))
	if !strings.HasPrefix(model, "gpt-image-") {
		return OpenAIImagesCapabilityNative
	}
	if req.Stream || req.N != 1 || req.HasMask || req.HasNativeOptions {
		return OpenAIImagesCapabilityNative
	}
	if (req.IsEdits() && !req.Multipart) || (!req.IsEdits() && req.HasImageInputs()) {
		return OpenAIImagesCapabilityNative
	}
	if req.ResponseFormat != "" && req.ResponseFormat != "b64_json" {
		return OpenAIImagesCapabilityNative
	}
	return OpenAIImagesCapabilityBasic
}

func hasOpenAINativeImageOptions(exists func(path string) bool) bool {
	for _, path := range []string{
		"background",
		"quality",
		"complexity",
		"style",
		"output_format",
		"output_compression",
		"moderation",
		"input_fidelity",
		"partial_images",
		"frame_count",
		"frame_duration_ms",
		"svg",
		"markup",
	} {
		if exists(path) {
			return true
		}
	}
	return false
}

func isOpenAINativeImageOption(name string) bool {
	switch strings.TrimSpace(strings.ToLower(name)) {
	case "background", "quality", "complexity", "style", "output_format", "output_compression", "moderation", "input_fidelity", "partial_images", "frame_count", "frame_duration_ms", "svg", "markup":
		return true
	default:
		return false
	}
}

func normalizeOpenAIImageSizeTier(size string) string {
	return NormalizeImageBillingTierOrDefault(size)
}

func (s *OpenAIGatewayService) ForwardImages(
	ctx context.Context,
	c *gin.Context,
	account *Account,
	body []byte,
	parsed *OpenAIImagesRequest,
	channelMappedModel string,
) (*OpenAIForwardResult, error) {
	if parsed == nil {
		return nil, fmt.Errorf("parsed images request is required")
	}
	if account == nil {
		return nil, fmt.Errorf("images account is required")
	}
	switch account.Type {
	case AccountTypeAPIKey:
		return s.forwardOpenAIImagesAPIKey(ctx, c, account, body, parsed, channelMappedModel)
	case AccountTypeOAuth, AccountTypeSetupToken:
		return s.forwardOpenAIImagesOAuth(ctx, c, account, parsed, channelMappedModel)
	default:
		return nil, fmt.Errorf("unsupported account type: %s", account.Type)
	}
}

func (s *OpenAIGatewayService) forwardOpenAIImagesAPIKey(
	ctx context.Context,
	c *gin.Context,
	account *Account,
	body []byte,
	parsed *OpenAIImagesRequest,
	channelMappedModel string,
) (*OpenAIForwardResult, error) {
	startTime := time.Now()
	requestModel := strings.TrimSpace(parsed.Model)
	if mapped := strings.TrimSpace(channelMappedModel); mapped != "" {
		requestModel = mapped
	}
	if err := validateCompatibleImagesModel(requestModel); err != nil {
		return nil, err
	}
	upstreamModel := account.GetMappedModel(requestModel)
	if err := validateCompatibleImagesModel(upstreamModel); err != nil {
		return nil, err
	}
	SetOpsUpstreamModel(c, upstreamModel)
	webImageVersion := privateImageAPIVersion(account)
	webImage := webImageVersion != 0
	if webImage && parsed.rejectionEvidence != nil && parsed.rejectionEvidence.outstanding != 0 {
		return nil, webImageUncertainFailure("A previous image attempt did not return a confirmed outcome")
	}
	if webImage && parsed.IsEdits() && !parsed.Multipart {
		err := &OpenAIImagesUpstreamError{
			StatusCode: http.StatusBadRequest,
			ErrorType:  "invalid_request_error",
			Message:    "Image edits for this provider require multipart/form-data. Upload a reference file using image or image[].",
		}
		writeOpenAIImagesUpstreamErrorResponse(c, err)
		return nil, err
	}
	logger.LegacyPrintf(
		"service.openai_gateway",
		"[OpenAI] Images request routing request_model=%s upstream_model=%s endpoint=%s account_type=%s",
		strings.TrimSpace(parsed.Model),
		upstreamModel,
		parsed.Endpoint,
		account.Type,
	)
	forceNonStreamingBatch := parsed.Stream && parsed.N > 1
	forwardBody, forwardContentType, err := rewriteOpenAIImagesRequest(body, parsed.ContentType, upstreamModel, forceNonStreamingBatch)
	if err != nil {
		return nil, err
	}
	// 生图是长耗时、上游侧已产生实际成本的操作：客户端中途断开不应连带取消上游请求。
	// detachStreamUpstreamContext 在非流式时原样返回请求 context，于是客户端一断开
	// 就把已经在出图的上游调用打断成 context canceled，网关记 502、不扣费，而上游那边
	// 图已经生成并计费。同一端点的 OAuth 分支 forwardOpenAIImagesOAuth 以及 Grok 媒体
	// 路径本来就无条件脱钩，这里对齐；上游侧仍由 ResponseHeaderTimeout 兜底。
	upstreamCtx, releaseUpstreamCtx := detachUpstreamContext(ctx, s.openAIImageDrainTimeout())
	defer releaseUpstreamCtx()

	token, _, err := s.getRequestCredential(upstreamCtx, c, account)
	if err != nil {
		return nil, err
	}
	upstreamReq, err := s.buildOpenAIImagesRequest(upstreamCtx, c, account, forwardBody, forwardContentType, token, parsed.Endpoint)
	if err != nil {
		return nil, err
	}
	if forceNonStreamingBatch {
		upstreamReq.Header.Set("Accept", "application/json")
	}
	mixedRoute := parsed.requiresImageAdmissionProof()
	if webImage || mixedRoute {
		upstreamReq = upstreamReq.WithContext(WithHTTPUpstreamRedirectsDisabled(upstreamReq.Context()))
	}
	if webImage {
		upstreamReq.Header.Set("X-KKai-Image-Request-Id", webImageRequestID(c))
	}

	proxyURL := ""
	if account.ProxyID != nil && account.Proxy != nil {
		proxyURL = account.Proxy.URL()
	}
	upstreamStart := time.Now()
	upstreamReq, sendState := trackOpenAIUpstreamSend(upstreamReq)
	parsed.rejectionEvidence.dispatch(0)
	resp, err := s.doOpenAIUpstream(upstreamReq, proxyURL, account)
	SetOpsLatencyMs(c, OpsUpstreamLatencyMsKey, time.Since(upstreamStart).Milliseconds())
	if err != nil {
		if resp == nil && sendState.mayFailover(ctx, c, err) {
			parsed.rejectionEvidence.notSent()
			return nil, s.handleOpenAIUpstreamTransportError(ctx, c, account, err, false)
		}
		parsed.hasUnprovenOutcome = true
		safeErr := sanitizeUpstreamErrorMessage(err.Error())
		setOpsUpstreamError(c, 0, safeErr, "")
		appendOpsUpstreamError(c, OpsUpstreamErrorEvent{
			ProxyID:            opsUpstreamProxyID(account),
			ProxyName:          opsUpstreamProxyName(account),
			Platform:           account.Platform,
			AccountID:          account.ID,
			AccountName:        account.Name,
			UpstreamStatusCode: 0,
			UpstreamURL:        safeUpstreamURL(upstreamReq.URL.String()),
			Kind:               "request_error",
			Message:            safeErr,
		})
		if webImage || mixedRoute {
			return nil, webImageUncertainFailure("Image service did not return a completed result")
		}
		return nil, fmt.Errorf("upstream request failed: %s", safeErr)
	}
	if mixedRoute && !webImage && resp.StatusCode >= 300 && resp.StatusCode < 400 {
		_ = resp.Body.Close()
		setOpsUpstreamError(c, resp.StatusCode, "Image provider returned a redirect", "")
		return nil, webImageUncertainFailure("The image provider did not return a confirmed outcome")
	}
	if resp.StatusCode >= 400 || (webImage && resp.StatusCode >= 300) {
		respBody, readErr := readUpstreamResponseBodyLimited(resp.Body, openAIUpstreamErrorBodyReadLimitForConfig(s.cfg))
		_ = resp.Body.Close()
		if readErr != nil {
			parsed.hasUnprovenOutcome = true
			setOpsUpstreamError(c, resp.StatusCode, "Image provider error response could not be read completely", "")
			if webImage || mixedRoute {
				return nil, webImageUncertainFailure("Image service did not return a completed result")
			}
			return nil, fmt.Errorf("image provider error response incomplete: %w", readErr)
		}
		if webImageVersion == 2 {
			var protocolErr error
			respBody, protocolErr = privateImageV2ErrorBody(respBody, parsed.N)
			if protocolErr != nil || !isPrivateImageV2JSON(resp) {
				parsed.hasUnprovenOutcome = true
				return nil, stopWebImageFailover(c, account, resp, "")
			}
		}
		definitive := !webImage && openAIImagesDefinitiveFailure(respBody)
		webRejected := webImage && webImageAdmissionRejection(resp.StatusCode, respBody)
		rateRejected := resp.StatusCode == http.StatusTooManyRequests &&
			(webRejected || (!webImage && explicitImageRateLimit(resp.StatusCode, respBody)))
		if webRejected || rateRejected && trustedOpenAIImageHTTPResponse(upstreamReq, resp, false) {
			parsed.rejectionEvidence.notSubmitted(rateRejected)
		} else if rateRejected {
			parsed.rejectionEvidence.rejected(true)
		} else if definitive && resp.StatusCode == http.StatusBadGateway {
			parsed.rejectionEvidence.rejected(false)
		}
		if !definitive && !webRejected {
			parsed.hasUnprovenOutcome = true
		}
		respBody = s.redactAgentIdentitySensitiveBody(upstreamCtx, account, respBody)
		resp.Body = io.NopCloser(bytes.NewReader(respBody))
		upstreamMsg := strings.TrimSpace(extractUpstreamErrorMessage(respBody))
		upstreamMsg = sanitizeOpenAIImagesFailureMessage(upstreamMsg, token, account.GetCredential("base_url"), proxyURL)
		if webImage && !rateRejected {
			if resultErr := webImageResultError(resp.StatusCode, respBody); resultErr != nil {
				recordWebImageHTTPError(c, account, resp, resultErr.Message)
				MarkOpenAIImagesRetryExhausted(c)
				if c.Writer.Written() && isEventStreamResponse(c.Writer.Header()) {
					_ = s.writeOpenAIImagesStreamEvent(c, c.Writer, "error", buildOpenAIImagesStreamErrorBodyFromUpstream(resultErr))
				} else {
					writeOpenAIImagesUpstreamErrorResponse(c, resultErr)
				}
				return nil, resultErr
			}
			if webRejected {
				clientErr := openAIImagesUpstreamErrorFromHTTP(resp.StatusCode, resp.Header, respBody)
				clientErr.ErrorType = "invalid_request_error"
				clientErr.Code = safeOpenAIImagesFailureIdentifier(clientErr.Code, token, account.GetCredential("base_url"), proxyURL)
				clientErr.Message = upstreamMsg
				clientErr.Param = webImageValidationParam(respBody)
				recordWebImageHTTPError(c, account, resp, clientErr.clientMessage())
				writeOpenAIImagesUpstreamErrorResponse(c, clientErr)
				return nil, clientErr
			}
			return nil, stopWebImageFailover(c, account, resp, upstreamMsg)
		}
		if isOpenAIImagesInsufficientBalance(respBody) {
			appendOpsUpstreamError(c, OpsUpstreamErrorEvent{
				ProxyID:            opsUpstreamProxyID(account),
				ProxyName:          opsUpstreamProxyName(account),
				Platform:           account.Platform,
				AccountID:          account.ID,
				AccountName:        account.Name,
				UpstreamStatusCode: resp.StatusCode,
				UpstreamRequestID:  resp.Header.Get("x-request-id"),
				UpstreamURL:        safeUpstreamURL(upstreamReq.URL.String()),
				Kind:               "failover",
				Message:            OpenAIImagesInsufficientBalanceMessage,
			})
			s.coolOpenAIImagesInsufficientBalance(upstreamCtx, account)
			return nil, newOpenAIImagesInsufficientBalanceFailoverError(resp.StatusCode, resp.Header, respBody)
		}
		if s.shouldFailoverOpenAIUpstreamResponse(account, resp.StatusCode, upstreamMsg, respBody) {
			appendOpsUpstreamError(c, OpsUpstreamErrorEvent{
				ProxyID:            opsUpstreamProxyID(account),
				ProxyName:          opsUpstreamProxyName(account),
				Platform:           account.Platform,
				AccountID:          account.ID,
				AccountName:        account.Name,
				UpstreamStatusCode: resp.StatusCode,
				UpstreamRequestID:  resp.Header.Get("x-request-id"),
				UpstreamURL:        safeUpstreamURL(upstreamReq.URL.String()),
				Kind:               "failover",
				Message:            upstreamMsg,
			})
			shouldDisable := s.handleFailoverSideEffects(upstreamCtx, resp, account, respBody, upstreamModel)
			retryableOnSameAccount := !shouldDisable && account.IsPoolMode() && account.IsPoolModeRetryableStatus(resp.StatusCode)
			if account.IsOpenAIOAuthLike() && resp.StatusCode == http.StatusTooManyRequests {
				return nil, s.newOpenAIAccountFailoverError(account, resp.StatusCode, resp.Header, respBody, upstreamMsg, shouldDisable, retryableOnSameAccount)
			}
			if isOpenAIHTTPUpstreamAccessStateError(resp.StatusCode, upstreamMsg, respBody) {
				return nil, newOpenAIUpstreamFailoverError(resp.StatusCode, resp.Header, respBody, upstreamMsg, retryableOnSameAccount)
			}
			failover := &UpstreamFailoverError{
				StatusCode: resp.StatusCode, ResponseBody: respBody, RetryableOnSameAccount: retryableOnSameAccount,
				ImageOutcomeDefinitive: definitive && !parsed.hasUnprovenOutcome,
				ImageFailureMessage:    upstreamMsg,
			}
			if webImage && rateRejected {
				failover.Reason = ChatGPTWebImageAdmissionBusy
				hint, delay := WebImageRetryAfter(resp.Header, time.Now())
				if hint != "" {
					failover.ResponseHeaders = http.Header{"Retry-After": {hint}}
				}
				failover.SameAccountRetryMax = 1
				failover.SameAccountRetryDelay = delay
				failover.RetryableOnSameAccount = retryableOnSameAccount && hint != "" && delay <= 10*time.Second
			}
			return nil, failover
		}
		return s.handleOpenAIImagesErrorResponse(upstreamCtx, resp, c, account, []string{token, account.GetCredential("base_url"), proxyURL}, upstreamModel)
	}
	defer func() { _ = resp.Body.Close() }()

	var usage OpenAIUsage
	var imageCount int
	var firstTokenMs *int
	upstreamStream := parsed.Stream && !forceNonStreamingBatch
	if upstreamStream && isEventStreamResponse(resp.Header) {
		if webImageVersion == 1 {
			return nil, stopWebImageFailover(c, account, resp, "")
		}
		var streamUsage OpenAIUsage
		var streamCount int
		var streamSizes []string
		var ttft *int
		if webImageVersion == 2 {
			streamUsage, streamCount, streamSizes, ttft, err = s.handlePrivateImageV2SSE(resp, c, startTime, parsed)
			if err != nil {
				parsed.hasUnprovenOutcome = true
				if streamCount == 0 {
					return nil, stopWebImageFailover(c, account, resp, "")
				}
			}
		} else {
			parsed.hasUnprovenOutcome = true
			streamUsage, streamCount, streamSizes, ttft, err = s.handleOpenAIImagesStreamingResponse(resp, c, startTime, nil)
		}
		if err != nil {
			if streamCount > 0 {
				return &OpenAIForwardResult{
					RequestID:        resp.Header.Get("x-request-id"),
					UpstreamHeaders:  resp.Header,
					Usage:            streamUsage,
					Model:            requestModel,
					UpstreamModel:    upstreamModel,
					Stream:           upstreamStream,
					ResponseHeaders:  resp.Header.Clone(),
					Duration:         time.Since(startTime),
					FirstTokenMs:     ttft,
					ImageEndpoint:    true,
					ImageCount:       streamCount,
					ImageSize:        parsed.SizeTier,
					ImageInputSize:   parsed.Size,
					ImageOutputSizes: streamSizes,
				}, err
			}
			return nil, err
		}
		usage = streamUsage
		imageCount = resolveBillableImageCount(streamCount)
		imageOutputSizes := streamSizes
		firstTokenMs = ttft
		return &OpenAIForwardResult{
			RequestID:        resp.Header.Get("x-request-id"),
			UpstreamHeaders:  resp.Header,
			Usage:            usage,
			Model:            requestModel,
			UpstreamModel:    upstreamModel,
			Stream:           upstreamStream,
			ResponseHeaders:  resp.Header.Clone(),
			Duration:         time.Since(startTime),
			FirstTokenMs:     firstTokenMs,
			ImageEndpoint:    true,
			ImageCount:       imageCount,
			ImageSize:        parsed.SizeTier,
			ImageInputSize:   parsed.Size,
			ImageOutputSizes: imageOutputSizes,
		}, nil
	} else {
		var nonStreamCount int
		var nonStreamSizes []string
		if webImageVersion == 2 {
			nonStreamCount, err = s.handlePrivateImageV2JSON(ctx, resp, c, account, parsed)
		} else {
			usage, nonStreamCount, nonStreamSizes, err = s.handleOpenAIImagesNonStreamingResponse(upstreamCtx, resp, c, account, parsed, token, proxyURL, webImage)
		}
		if err != nil && nonStreamCount == 0 {
			return nil, err
		}
		imageCount = resolveBillableImageCount(nonStreamCount)
		return &OpenAIForwardResult{
			RequestID:        resp.Header.Get("x-request-id"),
			UpstreamHeaders:  resp.Header,
			Usage:            usage,
			Model:            requestModel,
			UpstreamModel:    upstreamModel,
			Stream:           upstreamStream,
			ResponseHeaders:  resp.Header.Clone(),
			Duration:         time.Since(startTime),
			FirstTokenMs:     firstTokenMs,
			ImageEndpoint:    true,
			ImageCount:       imageCount,
			ImageSize:        parsed.SizeTier,
			ImageInputSize:   parsed.Size,
			ImageOutputSizes: nonStreamSizes,
		}, err
	}
}

// IsChatGPTWebImageAccount identifies the authenticated private image service.
func IsChatGPTWebImageAccount(account *Account) bool {
	return privateImageAPIVersion(account) != 0
}

func privateImageAPIVersion(account *Account) int {
	if account == nil || account.Platform != PlatformOpenAI || account.Type != AccountTypeAPIKey {
		return 0
	}
	switch strings.TrimRight(account.GetOpenAIBaseURL(), "/") {
	case "http://kkai-chatgpt-web-image:8080/v1":
		return 1
	case "http://kkai-chatgpt-web-image:8080/v2":
		return 2
	}
	return 0
}

func webImageRequestID(c *gin.Context) string {
	const outboundKey = "kkai_web_image_request_id"
	if requestID := c.GetString(outboundKey); requestID != "" {
		return requestID
	}
	requestID, _ := c.Request.Context().Value(ctxkey.RequestID).(string)
	id, err := uuid.Parse(requestID)
	incomingID := strings.TrimSpace(strings.ToValidUTF8(c.GetHeader("X-Request-ID"), ""))
	if err != nil || id.String() != requestID || requestID == incomingID {
		requestID = uuid.NewString()
		logger.FromContext(c.Request.Context()).Info("openai.images.web_image_request_id",
			zap.String("web_image_request_id", requestID))
	}
	c.Set(outboundKey, requestID)
	return requestID
}

func stopWebImageFailover(c *gin.Context, account *Account, resp *http.Response, message string) error {
	if message == "" {
		message = "Image service did not return a completed result"
	}
	recordWebImageHTTPError(c, account, resp, message)
	return webImageUncertainFailure(message)
}

func recordWebImageHTTPError(c *gin.Context, account *Account, resp *http.Response, message string) {
	setOpsUpstreamError(c, resp.StatusCode, message, "")
	appendOpsUpstreamError(c, OpsUpstreamErrorEvent{
		Platform: account.Platform, AccountID: account.ID, AccountName: account.Name,
		UpstreamStatusCode: resp.StatusCode, UpstreamRequestID: resp.Header.Get("X-Request-ID"),
		Kind: "http_error", Message: message,
	})
}

func webImageUncertainFailure(message string) *UpstreamFailoverError {
	return &UpstreamFailoverError{
		StatusCode: http.StatusBadGateway, NextAccountAction: NextAccountStop,
		Reason: ChatGPTWebImageUncertainOutcome, ImageFailureMessage: message,
	}
}

func (s *OpenAIGatewayService) buildOpenAIImagesRequest(
	ctx context.Context,
	c *gin.Context,
	account *Account,
	body []byte,
	contentType string,
	token string,
	endpoint string,
) (*http.Request, error) {
	targetURL := openAIImagesGenerationsURL
	if endpoint == openAIImagesEditsEndpoint {
		targetURL = openAIImagesEditsURL
	}
	baseURL := account.GetOpenAIBaseURL()
	if baseURL != "" {
		validatedURL, err := s.validateUpstreamBaseURL(baseURL)
		if err != nil {
			return nil, err
		}
		targetURL = buildOpenAIImagesURL(validatedURL, endpoint)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req = req.WithContext(WithHTTPUpstreamProfile(req.Context(), HTTPUpstreamProfileOpenAI))
	authHeaders, err := s.buildOpenAIAuthenticationHeaders(ctx, account, token)
	if err != nil {
		return nil, fmt.Errorf("build openai authentication headers: %w", err)
	}
	for key, values := range authHeaders {
		for _, value := range values {
			req.Header.Add(key, value)
		}
	}
	for key, values := range c.Request.Header {
		if !openaiPassthroughAllowedHeaders[strings.ToLower(key)] {
			continue
		}
		for _, value := range values {
			req.Header.Add(key, value)
		}
	}
	customUA := account.GetOpenAIUserAgent()
	if customUA != "" {
		req.Header.Set("User-Agent", customUA)
	}
	if strings.TrimSpace(contentType) != "" {
		req.Header.Set("Content-Type", contentType)
	}
	// 账号级请求头覆写（仅 openai api_key 账号启用时生效；OAuth 路径 no-op）
	account.ApplyHeaderOverrides(req.Context(), req.Header)
	return req, nil
}

func buildOpenAIImagesURL(base string, endpoint string) string {
	return buildOpenAIEndpointURL(base, endpoint)
}

func rewriteOpenAIImagesRequest(body []byte, contentType string, model string, forceNonStreaming bool) ([]byte, string, error) {
	model = strings.TrimSpace(model)
	if model == "" && !forceNonStreaming {
		return body, contentType, nil
	}
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err == nil && strings.EqualFold(mediaType, "multipart/form-data") {
		rewrittenBody, rewrittenType, rewriteErr := rewriteOpenAIImagesMultipartRequest(body, contentType, model, forceNonStreaming)
		return rewrittenBody, rewrittenType, rewriteErr
	}
	rewritten := body
	if model != "" {
		rewritten, err = sjson.SetBytes(rewritten, "model", model)
		if err != nil {
			return nil, "", fmt.Errorf("rewrite image request model: %w", err)
		}
	}
	if forceNonStreaming {
		rewritten, err = sjson.SetBytes(rewritten, "stream", false)
		if err != nil {
			return nil, "", fmt.Errorf("rewrite image request stream: %w", err)
		}
	}
	return rewritten, contentType, nil
}

func rewriteOpenAIImagesMultipartRequest(body []byte, contentType string, model string, forceNonStreaming bool) ([]byte, string, error) {
	_, params, err := mime.ParseMediaType(contentType)
	if err != nil {
		return nil, "", fmt.Errorf("parse multipart content-type: %w", err)
	}
	boundary := strings.TrimSpace(params["boundary"])
	if boundary == "" {
		return nil, "", fmt.Errorf("multipart boundary is required")
	}

	reader := multipart.NewReader(bytes.NewReader(body), boundary)
	var buffer bytes.Buffer
	writer := multipart.NewWriter(&buffer)
	modelWritten := false
	streamWritten := false

	for {
		part, err := reader.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, "", fmt.Errorf("read multipart body: %w", err)
		}

		formName := strings.TrimSpace(part.FormName())
		partHeader := cloneMultipartHeader(part.Header)
		target, err := writer.CreatePart(partHeader)
		if err != nil {
			_ = part.Close()
			return nil, "", fmt.Errorf("create multipart part: %w", err)
		}

		if formName == "model" && part.FileName() == "" && model != "" {
			if _, err := target.Write([]byte(model)); err != nil {
				_ = part.Close()
				return nil, "", fmt.Errorf("rewrite multipart model: %w", err)
			}
			modelWritten = true
			_ = part.Close()
			continue
		}
		if formName == "stream" && part.FileName() == "" && forceNonStreaming {
			if _, err := target.Write([]byte("false")); err != nil {
				_ = part.Close()
				return nil, "", fmt.Errorf("rewrite multipart stream: %w", err)
			}
			streamWritten = true
			_ = part.Close()
			continue
		}
		if _, err := io.Copy(target, part); err != nil {
			_ = part.Close()
			return nil, "", fmt.Errorf("copy multipart part: %w", err)
		}
		_ = part.Close()
	}

	if model != "" && !modelWritten {
		if err := writer.WriteField("model", model); err != nil {
			return nil, "", fmt.Errorf("append multipart model field: %w", err)
		}
	}
	if forceNonStreaming && !streamWritten {
		if err := writer.WriteField("stream", "false"); err != nil {
			return nil, "", fmt.Errorf("append multipart stream field: %w", err)
		}
	}
	if err := writer.Close(); err != nil {
		return nil, "", fmt.Errorf("finalize multipart body: %w", err)
	}
	return buffer.Bytes(), writer.FormDataContentType(), nil
}

func cloneMultipartHeader(src textproto.MIMEHeader) textproto.MIMEHeader {
	dst := make(textproto.MIMEHeader, len(src))
	for key, values := range src {
		copied := make([]string, len(values))
		copy(copied, values)
		dst[key] = copied
	}
	return dst
}

func (s *OpenAIGatewayService) handleOpenAIImagesNonStreamingResponse(
	ctx context.Context,
	resp *http.Response,
	c *gin.Context,
	account *Account,
	parsed *OpenAIImagesRequest,
	token string,
	proxyURL string,
	webImage bool,
) (OpenAIUsage, int, []string, error) {
	onTooLarge := openAITooLargeError
	if webImage {
		onTooLarge = nil // The caller must write the retry-exhausted header before the error.
	}
	body, err := ReadUpstreamResponseBody(resp.Body, s.cfg, c, onTooLarge)
	if err != nil {
		parsed.hasUnprovenOutcome = true
		if webImage {
			return OpenAIUsage{}, 0, nil, stopWebImageFailover(c, account, resp, "")
		}
		return OpenAIUsage{}, 0, nil, err
	}
	var webImageCount int
	var webImageSizes []string
	if webImage {
		webImageCount, webImageSizes = webImageResponseOutputs(body)
		if webImageCount == 0 {
			message := sanitizeOpenAIImagesFailureMessage(gjson.GetBytes(body, "error.message").Str, token, account.GetCredential("base_url"), proxyURL)
			return OpenAIUsage{}, 0, nil, stopWebImageFailover(c, account, resp, message)
		}
	}
	if resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices {
		errorObject := gjson.GetBytes(body, "error")
		if !webImage && errorObject.IsObject() && extractOpenAIImageCountFromJSONBytes(body) == 0 {
			definitive := openAIImagesDefinitiveFailure(body)
			if explicitImageRateLimit(resp.StatusCode, body) {
				parsed.rejectionEvidence.rejected(true)
			} else if definitive && resp.StatusCode == http.StatusOK {
				parsed.rejectionEvidence.rejected(false)
			}
			if !definitive {
				parsed.hasUnprovenOutcome = true
			}
			upstreamError := openAIImagesUpstreamErrorFromGJSON(errorObject, strings.TrimSpace(resp.Header.Get("x-request-id")))
			// gjson.String() also renders objects and numbers. Only actual
			// string fields may select a dedicated client error contract.
			if errorObject.Get("type").Type != gjson.String {
				upstreamError.ErrorType = ""
			}
			if errorObject.Get("code").Type != gjson.String {
				upstreamError.Code = ""
			}
			upstreamError.StatusCode = openAIImagesSSEErrorStatus(upstreamError.ErrorType, upstreamError.Code)
			upstreamMessage := "Image provider returned an error"
			if message := errorObject.Get("message"); message.Type == gjson.String {
				upstreamMessage = sanitizeOpenAIImagesFailureMessage(message.Str, token, account.GetCredential("base_url"), proxyURL)
			}
			policyError := isOpenAIImagesContentPolicyRefusal(upstreamError.ErrorType + " " + upstreamError.Code)
			if policyError {
				upstreamMessage = "Image generation was blocked by the provider's content policy"
			}
			providerDetails := make([]string, 0, 2)
			for _, field := range []struct{ name, value string }{
				{"provider_error_type", upstreamError.ErrorType},
				{"provider_error_code", upstreamError.Code},
			} {
				if value := safeOpenAIImagesFailureIdentifier(field.value, token, account.GetCredential("base_url"), proxyURL); value != "" {
					providerDetails = append(providerDetails, field.name+"="+value)
				}
			}
			detail := strings.Join(providerDetails, " ")
			if upstreamMessage == "" {
				upstreamMessage = "Image provider returned an error"
			}
			setOpsUpstreamError(c, resp.StatusCode, upstreamMessage, detail)
			appendOpsUpstreamError(c, OpsUpstreamErrorEvent{
				Platform:           account.Platform,
				AccountID:          account.ID,
				AccountName:        account.Name,
				UpstreamStatusCode: resp.StatusCode,
				UpstreamRequestID:  strings.TrimSpace(resp.Header.Get("x-request-id")),
				Kind:               "http_error",
				Message:            upstreamMessage,
				Detail:             detail,
			})

			clientError := &OpenAIImagesUpstreamError{
				StatusCode:             http.StatusBadGateway,
				ErrorType:              "upstream_error",
				Message:                upstreamMessage,
				UpstreamRequestID:      strings.TrimSpace(resp.Header.Get("x-request-id")),
				ImageOutcomeDefinitive: definitive && !parsed.hasUnprovenOutcome,
			}
			if clientError.ImageOutcomeDefinitive {
				clientError.Code = "image_provider_error"
			} else if upstreamError.StatusCode < http.StatusInternalServerError {
				// Keep structured policy/auth/validation errors on their own
				// contract instead of turning them into generic image failures.
				clientError.StatusCode = upstreamError.StatusCode
				if value := safeOpenAIImagesFailureIdentifier(upstreamError.ErrorType, token, account.GetCredential("base_url"), proxyURL); value != "" {
					clientError.ErrorType = value
				}
				if value := safeOpenAIImagesFailureIdentifier(upstreamError.Code, token, account.GetCredential("base_url"), proxyURL); value != "" && !strings.EqualFold(value, "image_provider_error") {
					clientError.Code = value
				}
			}
			if isOpenAIImagesInsufficientBalance(body) {
				clientError.StatusCode = http.StatusPaymentRequired
				clientError.Code = OpenAIImagesInsufficientBalanceCode
				clientError.Message = OpenAIImagesInsufficientBalanceMessage
			}
			if policyError {
				clientError.StatusCode = http.StatusBadRequest
				clientError.ErrorType = "image_generation_user_error"
				clientError.Code = "content_policy_violation"
			}
			if parsed.requiresImageAdmissionProof() && clientError.StatusCode >= http.StatusInternalServerError {
				MarkOpenAIImagesRetryExhausted(c)
				clientError.Code = "upstream_outcome_unknown"
			}
			responseAlreadyCommitted := c != nil && c.Writer != nil && c.Writer.Written()
			writeOpenAIImagesUpstreamErrorResponse(c, clientError)
			if responseAlreadyCommitted {
				MarkOpsStreamErrorValue(c, OpsStreamError{
					ErrType:         clientError.ErrorType,
					Code:            clientError.Code,
					Message:         clientError.Message,
					IntendedStatus:  clientError.StatusCode,
					CountTowardsSLA: true,
					NonStream:       true,
				})
			}
			return OpenAIUsage{}, 0, nil, clientError
		}
		if errorObject.Exists() && (webImage || extractOpenAIImageCountFromJSONBytes(body) > 0) {
			// Deliverable images take precedence over a contradictory error.
			// In particular, do not forward a provider-supplied terminal marker
			// beside successful output to a consumer that checks errors first.
			body, err = sjson.DeleteBytes(body, "error")
			if err != nil {
				return OpenAIUsage{}, 0, nil, err
			}
		}
	}
	// A malformed or conflicting envelope can bypass the structured error
	// branch above. Never let a raw provider response certify our request.
	if bytes.Contains(body, []byte("kkai_image_")) || bytes.Contains(body, []byte(`\u`)) {
		body, _ = stripUnprovenImageFailureCode(body)
	}
	body = s.backfillOpenAIImagesB64JSON(ctx, account, parsed, body)
	responseheaders.WriteFilteredHeaders(c.Writer.Header(), resp.Header, s.responseHeaderFilter)
	contentType := "application/json"
	if s.cfg != nil && !s.cfg.Security.ResponseHeaders.Enabled {
		if upstreamType := resp.Header.Get("Content-Type"); upstreamType != "" {
			contentType = upstreamType
		}
	}
	c.Data(resp.StatusCode, contentType, body)

	usage, _ := extractOpenAIUsageFromJSONBytes(body)
	if webImage {
		return usage, webImageCount, webImageSizes, nil
	}
	return usage, extractOpenAIImageCountFromJSONBytes(body), collectOpenAIResponseImageOutputSizesFromJSONBytes(body), nil
}

// The private service returns only inline images in data[].
func webImageResponseOutputs(body []byte) (int, []string) {
	if !gjson.ValidBytes(body) {
		return 0, nil
	}
	data := gjson.GetBytes(body, "data")
	if !data.IsArray() {
		return 0, nil
	}
	var count int
	var sizes []string
	data.ForEach(func(_, item gjson.Result) bool {
		if image := item.Get("b64_json"); image.Type == gjson.String && strings.TrimSpace(image.Str) != "" {
			count++
			if size := strings.TrimSpace(item.Get("size").Str); size != "" {
				sizes = append(sizes, size)
			}
		}
		return true
	})
	return count, sizes
}

func (s *OpenAIGatewayService) handleOpenAIImagesStreamingResponse(
	resp *http.Response,
	c *gin.Context,
	startTime time.Time,
	direct *OpenAIImagesRequest,
) (OpenAIUsage, int, []string, *int, error) {
	responseheaders.WriteFilteredHeaders(c.Writer.Header(), resp.Header, s.responseHeaderFilter)
	contentType := strings.TrimSpace(resp.Header.Get("Content-Type"))
	if direct != nil || contentType == "" {
		contentType = "text/event-stream"
	}
	c.Status(resp.StatusCode)
	c.Header("Content-Type", contentType)

	flusher, ok := c.Writer.(http.Flusher)
	if !ok {
		return OpenAIUsage{}, 0, nil, nil, fmt.Errorf("streaming is not supported by response writer")
	}

	usage := OpenAIUsage{}
	imageCounter := newOpenAIImageOutputCounter()
	var firstTokenMs *int
	clientDisconnected := false
	lastDownstreamWriteAt := time.Now()
	var fallbackBody bytes.Buffer
	fallbackBytes := int64(0)
	fallbackLimit := resolveUpstreamResponseReadLimit(s.cfg)
	seenSSEData := false
	fallbackTooLarge := false
	var sseData openAISSEDataAccumulator
	// Keep raw passthrough frames until their delimiter so a rejected event is
	// never completed downstream by the gateway's own error frame. These strings
	// share storage with sseData and are bounded by the same SSE event limits.
	var pendingRawLines []string
	discardRawEvent := func() {
		clear(pendingRawLines)
		pendingRawLines = pendingRawLines[:0]
	}
	flushRawEvent := func() {
		defer discardRawEvent()
		if clientDisconnected || len(pendingRawLines) == 0 {
			return
		}
		for _, line := range pendingRawLines {
			if _, writeErr := io.WriteString(c.Writer, line); writeErr != nil {
				clientDisconnected = true
				logger.LegacyPrintf("service.openai_gateway", "[OpenAI] Images stream client disconnected, continue draining upstream for billing")
				return
			}
		}
		flusher.Flush()
		lastDownstreamWriteAt = time.Now()
	}
	defer discardRawEvent()
	var streamErr error
	finish := func() error {
		if streamErr != nil {
			return streamErr
		}
		if direct == nil {
			return nil
		}
		if !seenSSEData || imageCounter.Count() == 0 {
			return newOpenAIUpstreamStreamReadError(ErrOpenAIUpstreamStreamTruncated)
		}
		return nil
	}

	processSSEData := func(dataBytes []byte) {
		if streamErr != nil {
			return
		}
		seenSSEData = true
		fallbackBody.Reset()
		fallbackBytes = 0
		if direct != nil && strings.HasSuffix(gjson.GetBytes(dataBytes, "type").String(), ".completed") {
			if size := detectOpenAIImageResultSize(gjson.GetBytes(dataBytes, "b64_json").String()); size != "" {
				dataBytes, _ = sjson.SetBytes(dataBytes, "size", size)
			}
		}
		if sanitized, changed := stripUnprovenImageFailureCode(dataBytes); changed {
			dataBytes = sanitized
			if direct == nil {
				wroteData := false
				for index, line := range pendingRawLines {
					if _, isData := extractOpenAISSEDataLine(strings.TrimRight(line, "\r\n")); !isData {
						continue
					}
					pendingRawLines[index] = ""
					if !wroteData {
						pendingRawLines[index] = "data: " + string(dataBytes) + "\n"
						wroteData = true
					}
				}
			}
		}
		mergeOpenAIUsage(&usage, dataBytes)
		imageCounter.AddSSEData(dataBytes)
		if direct == nil && imageCounter.Count() == 0 && imageRequestRequiresAdmissionProof(c) {
			if upstreamErr := openAIImagesUpstreamErrorFromSSEPayload(dataBytes); upstreamErr != nil {
				discardRawEvent()
				streamErr = upstreamErr
				upstreamErr.Message = sanitizeOpenAIImagesFailureMessage(upstreamErr.clientMessage())
				s.tryWriteOpenAIImagesStreamEvent(c, flusher, &clientDisconnected, &lastDownstreamWriteAt, "error", buildOpenAIImagesStreamErrorBodyFromUpstream(upstreamErr))
				return
			}
		}
		if direct == nil || string(dataBytes) == "[DONE]" {
			return
		}
		if directUsage, ok := codexDirectImagesUsage(dataBytes); ok {
			mergeOpenAIUsageNonZero(&usage, directUsage)
		}
		if observer := upstreamResponseModelObserverFromContext(c); observer != nil {
			observer.Observe(gjson.GetBytes(dataBytes, "model").String(), strings.HasSuffix(gjson.GetBytes(dataBytes, "type").String(), ".completed"))
		}
		if upstreamErr := openAIImagesUpstreamErrorFromSSEPayload(dataBytes); upstreamErr != nil {
			streamErr = upstreamErr
			if IsOpenAIImagesRetryableUpstreamError(upstreamErr) && imageCounter.Count() == 0 {
				return
			}
		}
		if !gjson.ValidBytes(dataBytes) {
			streamErr = newOpenAIUpstreamStreamReadError(fmt.Errorf("invalid image stream JSON"))
			return
		}
		eventType := gjson.GetBytes(dataBytes, "type").String()
		if direct != nil && strings.TrimSpace(direct.Model) != "" {
			dataBytes, _ = sjson.SetBytes(dataBytes, "model", strings.TrimSpace(direct.Model))
		}
		// 原生编辑事件可能仍使用 image_generation 前缀；对外维持既有编辑事件名。
		if strings.HasPrefix(eventType, "image_generation.") && direct.IsEdits() {
			eventType = strings.Replace(eventType, "image_generation.", "image_edit.", 1)
			dataBytes, _ = sjson.SetBytes(dataBytes, "type", eventType)
		}
		if direct.ResponseFormat == "url" {
			b64 := gjson.GetBytes(dataBytes, "b64_json").String()
			format := gjson.GetBytes(dataBytes, "output_format").String()
			if format == "" {
				format = direct.OutputFormat
			}
			dataBytes = codexDirectImageURL(dataBytes, "", format)
			// 既有流式契约在 url 模式同时保留 b64_json。
			if b64 != "" {
				dataBytes, _ = sjson.SetBytes(dataBytes, "b64_json", b64)
			}
		}
		if !clientDisconnected {
			if err := s.writeOpenAIImagesStreamEvent(c, flusher, eventType, dataBytes); err != nil {
				clientDisconnected = true
			} else {
				lastDownstreamWriteAt = time.Now()
			}
		}
	}

	flushSSEEvent := func() {
		sseData.Flush(processSSEData)
		flushRawEvent()
	}

	processLine := func(line []byte) {
		if len(line) == 0 {
			return
		}
		if firstTokenMs == nil {
			ms := int(time.Since(startTime).Milliseconds())
			firstTokenMs = &ms
		}
		rawLine := string(line)
		trimmedLine := strings.TrimRight(rawLine, "\r\n")
		if !clientDisconnected && direct == nil {
			pendingRawLines = append(pendingRawLines, rawLine)
		}
		if _, ok := extractOpenAISSEDataLine(trimmedLine); ok || strings.TrimSpace(trimmedLine) == "" {
			sseData.AddLine(trimmedLine, processSSEData)
			if strings.TrimSpace(trimmedLine) == "" {
				flushRawEvent()
			}
			return
		}
		if !seenSSEData && !fallbackTooLarge {
			fallbackBytes += int64(len(line))
			if fallbackBytes <= fallbackLimit {
				_, _ = fallbackBody.Write(line)
			} else {
				fallbackTooLarge = true
				fallbackBody.Reset()
			}
		}
	}

	finalizeFallbackBody := func() {
		if seenSSEData {
			return
		}
		if direct != nil && fallbackTooLarge {
			streamErr = ErrUpstreamResponseBodyTooLarge
			return
		}
		if fallbackBody.Len() == 0 {
			return
		}
		body := bytes.TrimSpace(fallbackBody.Bytes())
		if len(body) == 0 {
			return
		}
		if direct != nil {
			// Some native Images endpoints return complete JSON despite stream=true.
			// Emit completed events through the same accounting and output path as SSE.
			results, err := parseCodexDirectImagesResponse(body)
			if err != nil {
				streamErr = err
				return
			}
			root := gjson.ParseBytes(body)
			if observer := upstreamResponseModelObserverFromContext(c); observer != nil {
				observer.Observe(root.Get("model").String(), true)
			}
			usageRaw := []byte(root.Get("usage").Raw)
			for i, result := range results {
				var eventUsage []byte
				if i == len(results)-1 {
					eventUsage = usageRaw
				}
				payload := buildOpenAIImagesStreamCompletedPayload(
					openAIImagesStreamPrefix(direct)+".completed", result, direct.ResponseFormat, root.Get("created").Int(), eventUsage,
				)
				processSSEData(payload)
			}
			return
		}
		mergeOpenAIUsage(&usage, body)
		imageCounter.AddJSONResponse(body)
	}

	streamInterval := s.openAIImageStreamDataInterval()
	keepaliveInterval := s.openAIImageStreamKeepaliveInterval()
	if streamInterval <= 0 && keepaliveInterval <= 0 {
		reader := newBoundedSSELineReader(resp.Body, s.cfg)
		for {
			line, err := reader.ReadLine()
			if errors.Is(err, errSSETransportLimit) {
				discardRawEvent()
				s.tryWriteOpenAIImagesStreamLimitError(c, flusher, &clientDisconnected, &lastDownstreamWriteAt)
				_ = resp.Body.Close()
				return usage, imageCounter.Count(), imageCounter.Sizes(), firstTokenMs, err
			}
			processLine(line)
			if err == io.EOF {
				break
			}
			if err != nil {
				flushSSEEvent()
				if shouldClassifyOpenAIUpstreamStreamReadError(err, c.Request.Context()) {
					err = newOpenAIUpstreamStreamReadError(err)
				}
				return usage, imageCounter.Count(), imageCounter.Sizes(), firstTokenMs, err
			}
		}
		flushSSEEvent()
		finalizeFallbackBody()
		return usage, imageCounter.Count(), imageCounter.Sizes(), firstTokenMs, finish()
	}

	type readEvent struct {
		line []byte
		err  error
	}
	events := make(chan readEvent, 16)
	done := make(chan struct{})
	queueBudget := newSSEQueueBudget(s.cfg)
	sendEvent := func(ev readEvent) bool {
		if !queueBudget.acquire(len(ev.line), done) {
			return false
		}
		select {
		case events <- ev:
			return true
		case <-done:
			queueBudget.release(len(ev.line))
			return false
		}
	}
	var lastReadAt int64
	atomic.StoreInt64(&lastReadAt, time.Now().UnixNano())
	go func() {
		defer close(events)
		reader := newBoundedSSELineReader(resp.Body, s.cfg)
		for {
			line, err := reader.ReadLine()
			if len(line) > 0 {
				atomic.StoreInt64(&lastReadAt, time.Now().UnixNano())
			}
			if len(line) > 0 && !sendEvent(readEvent{line: line}) {
				return
			}
			if err == io.EOF {
				return
			}
			if err != nil {
				_ = sendEvent(readEvent{err: err})
				return
			}
		}
	}()
	defer close(done)

	var intervalTicker *time.Ticker
	if streamInterval > 0 {
		intervalTicker = time.NewTicker(streamInterval)
		defer intervalTicker.Stop()
	}
	var intervalCh <-chan time.Time
	if intervalTicker != nil {
		intervalCh = intervalTicker.C
	}

	var keepaliveTicker *time.Ticker
	if keepaliveInterval > 0 {
		keepaliveTicker = time.NewTicker(keepaliveInterval)
		defer keepaliveTicker.Stop()
	}
	var keepaliveCh <-chan time.Time
	if keepaliveTicker != nil {
		keepaliveCh = keepaliveTicker.C
	}

	for {
		select {
		case ev, ok := <-events:
			if ok {
				queueBudget.release(len(ev.line))
			}
			if !ok {
				flushSSEEvent()
				finalizeFallbackBody()
				return usage, imageCounter.Count(), imageCounter.Sizes(), firstTokenMs, finish()
			}
			if ev.err != nil {
				if errors.Is(ev.err, errSSETransportLimit) {
					discardRawEvent()
					s.tryWriteOpenAIImagesStreamLimitError(c, flusher, &clientDisconnected, &lastDownstreamWriteAt)
					_ = resp.Body.Close()
					return usage, imageCounter.Count(), imageCounter.Sizes(), firstTokenMs, ev.err
				}
				flushSSEEvent()
				if shouldClassifyOpenAIUpstreamStreamReadError(ev.err, c.Request.Context()) {
					ev.err = newOpenAIUpstreamStreamReadError(ev.err)
				}
				return usage, imageCounter.Count(), imageCounter.Sizes(), firstTokenMs, ev.err
			}
			processLine(ev.line)
		case <-intervalCh:
			lastRead := time.Unix(0, atomic.LoadInt64(&lastReadAt))
			if time.Since(lastRead) < streamInterval {
				continue
			}
			if clientDisconnected {
				return usage, imageCounter.Count(), imageCounter.Sizes(), firstTokenMs, fmt.Errorf("image stream incomplete after timeout")
			}
			logger.LegacyPrintf("service.openai_gateway", "[OpenAI] Images stream data interval timeout: interval=%s", streamInterval)
			_ = s.writeOpenAIImagesStreamEvent(c, flusher, "error", buildOpenAIImagesStreamErrorBody(fmt.Sprintf("upstream image stream idle for %s", streamInterval)))
			return usage, imageCounter.Count(), imageCounter.Sizes(), firstTokenMs, fmt.Errorf("image stream data interval timeout")
		case <-keepaliveCh:
			if clientDisconnected || time.Since(lastDownstreamWriteAt) < keepaliveInterval {
				continue
			}
			if _, writeErr := io.WriteString(c.Writer, ":\n\n"); writeErr != nil {
				clientDisconnected = true
				logger.LegacyPrintf("service.openai_gateway", "[OpenAI] Images stream client disconnected during keepalive, continue draining upstream for billing")
				continue
			}
			flusher.Flush()
			lastDownstreamWriteAt = time.Now()
		}
	}
}

func (s *OpenAIGatewayService) openAIImageStreamDataInterval() time.Duration {
	if s == nil || s.cfg == nil || s.cfg.Gateway.ImageStreamDataIntervalTimeout <= 0 {
		return 0
	}
	return time.Duration(s.cfg.Gateway.ImageStreamDataIntervalTimeout) * time.Second
}

func (s *OpenAIGatewayService) openAIImageStreamKeepaliveInterval() time.Duration {
	if s == nil || s.cfg == nil || s.cfg.Gateway.ImageStreamKeepaliveInterval <= 0 {
		return 0
	}
	return time.Duration(s.cfg.Gateway.ImageStreamKeepaliveInterval) * time.Second
}

func extractOpenAIImagesBillableCountFromJSONBytes(body []byte) int {
	if count := extractOpenAIImageCountFromJSONBytes(body); count > 0 {
		return count
	}
	if len(body) == 0 || !gjson.ValidBytes(body) {
		return 0
	}
	if count := int(gjson.GetBytes(body, "usage.images").Int()); count > 0 {
		return count
	}
	if count := int(gjson.GetBytes(body, "tool_usage.image_gen.images").Int()); count > 0 {
		return count
	}
	eventType := strings.TrimSpace(gjson.GetBytes(body, "type").String())
	if eventType == "" || !strings.HasSuffix(eventType, ".completed") {
		return 0
	}
	if gjson.GetBytes(body, "b64_json").Exists() || gjson.GetBytes(body, "url").Exists() {
		return 1
	}
	return 0
}

func mergeOpenAIUsage(dst *OpenAIUsage, body []byte) {
	if dst == nil {
		return
	}
	if parsed, ok := extractOpenAIUsageFromJSONBytes(body); ok {
		if parsed.InputTokens > 0 {
			dst.InputTokens = parsed.InputTokens
		}
		if parsed.OutputTokens > 0 {
			dst.OutputTokens = parsed.OutputTokens
		}
		if parsed.CacheReadInputTokens > 0 {
			dst.CacheReadInputTokens = parsed.CacheReadInputTokens
		}
		if parsed.ImageInputTokens > 0 {
			dst.ImageInputTokens = parsed.ImageInputTokens
		}
		if parsed.ImageOutputTokens > 0 {
			dst.ImageOutputTokens = parsed.ImageOutputTokens
		}
	}
}

func extractOpenAIImageCountFromJSONBytes(body []byte) int {
	return countOpenAIResponseImageOutputsFromJSONBytes(body)
}

type openAIImagePointerInfo struct {
	Pointer     string
	DownloadURL string
	B64JSON     string
	MimeType    string
	Prompt      string
}

func collectOpenAIImagePointers(body []byte) []openAIImagePointerInfo {
	if len(body) == 0 {
		return nil
	}
	prompt := ""
	for _, path := range []string{
		"message.metadata.dalle.prompt",
		"metadata.dalle.prompt",
		"revised_prompt",
	} {
		if value := strings.TrimSpace(gjson.GetBytes(body, path).String()); value != "" {
			prompt = value
			break
		}
	}
	matches := openAIImagePointerMatches(body)
	out := make([]openAIImagePointerInfo, 0, len(matches))
	for _, pointer := range matches {
		out = append(out, openAIImagePointerInfo{Pointer: pointer, Prompt: prompt})
	}
	return mergeOpenAIImagePointerInfos(out, collectOpenAIImageInlineAssets(body, prompt))
}

func openAIImagePointerMatches(body []byte) []string {
	raw := string(body)
	matches := make([]string, 0, 4)
	for _, prefix := range []string{"file-service://", "sediment://"} {
		start := 0
		for {
			idx := strings.Index(raw[start:], prefix)
			if idx < 0 {
				break
			}
			idx += start
			end := idx + len(prefix)
			for end < len(raw) {
				ch := raw[end]
				if ch != '-' && ch != '_' &&
					(ch < '0' || ch > '9') &&
					(ch < 'a' || ch > 'z') &&
					(ch < 'A' || ch > 'Z') {
					break
				}
				end++
			}
			matches = append(matches, raw[idx:end])
			start = end
		}
	}
	return dedupeStrings(matches)
}

func mergeOpenAIImagePointerInfos(existing []openAIImagePointerInfo, next []openAIImagePointerInfo) []openAIImagePointerInfo {
	if len(next) == 0 {
		return existing
	}
	seen := make(map[string]openAIImagePointerInfo, len(existing)+len(next))
	out := make([]openAIImagePointerInfo, 0, len(existing)+len(next))
	for _, item := range existing {
		if key := item.identityKey(); key != "" {
			seen[key] = item
		}
		out = append(out, item)
	}
	for _, item := range next {
		key := item.identityKey()
		if key == "" {
			continue
		}
		if existingItem, ok := seen[key]; ok {
			merged := mergeOpenAIImagePointerInfo(existingItem, item)
			if merged != existingItem {
				for i := range out {
					if out[i].identityKey() == key {
						out[i] = merged
						break
					}
				}
				seen[key] = merged
			}
			continue
		}
		seen[key] = item
		out = append(out, item)
	}
	return out
}

func (i openAIImagePointerInfo) identityKey() string {
	switch {
	case strings.TrimSpace(i.Pointer) != "":
		return "pointer:" + strings.TrimSpace(i.Pointer)
	case strings.TrimSpace(i.DownloadURL) != "":
		return "download:" + strings.TrimSpace(i.DownloadURL)
	case strings.TrimSpace(i.B64JSON) != "":
		b64 := strings.TrimSpace(i.B64JSON)
		if len(b64) > 64 {
			b64 = b64[:64]
		}
		return "b64:" + b64
	default:
		return ""
	}
}

func mergeOpenAIImagePointerInfo(existing, next openAIImagePointerInfo) openAIImagePointerInfo {
	merged := existing
	if strings.TrimSpace(merged.Pointer) == "" {
		merged.Pointer = next.Pointer
	}
	if strings.TrimSpace(merged.DownloadURL) == "" {
		merged.DownloadURL = next.DownloadURL
	}
	if strings.TrimSpace(merged.B64JSON) == "" {
		merged.B64JSON = next.B64JSON
	}
	if strings.TrimSpace(merged.MimeType) == "" {
		merged.MimeType = next.MimeType
	}
	if strings.TrimSpace(merged.Prompt) == "" {
		merged.Prompt = next.Prompt
	}
	return merged
}

func resolveOpenAIImageBytes(
	ctx context.Context,
	client *req.Client,
	headers http.Header,
	conversationID string,
	pointer openAIImagePointerInfo,
	errorBodyReadLimit int64,
) ([]byte, error) {
	if normalized := normalizeOpenAIImageBase64(pointer.B64JSON); normalized != "" {
		return base64.StdEncoding.DecodeString(normalized)
	}
	if downloadURL := strings.TrimSpace(pointer.DownloadURL); downloadURL != "" {
		return downloadOpenAIImageBytes(ctx, client, headers, downloadURL, errorBodyReadLimit)
	}
	if strings.TrimSpace(pointer.Pointer) == "" {
		return nil, fmt.Errorf("image asset is missing pointer, url, and base64 data")
	}
	downloadURL, err := fetchOpenAIImageDownloadURL(ctx, client, headers, conversationID, pointer.Pointer, errorBodyReadLimit)
	if err != nil {
		return nil, err
	}
	return downloadOpenAIImageBytes(ctx, client, headers, downloadURL, errorBodyReadLimit)
}

func normalizeOpenAIImageBase64(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if strings.HasPrefix(strings.ToLower(raw), "data:") {
		if idx := strings.Index(raw, ","); idx >= 0 && idx+1 < len(raw) {
			raw = raw[idx+1:]
		}
	}
	raw = strings.TrimSpace(raw)
	raw = strings.TrimRight(raw, "=") + strings.Repeat("=", (4-len(raw)%4)%4)
	if raw == "" {
		return ""
	}
	if _, err := base64.StdEncoding.DecodeString(raw); err != nil {
		return ""
	}
	return raw
}

func collectOpenAIImageInlineAssets(body []byte, fallbackPrompt string) []openAIImagePointerInfo {
	if len(body) == 0 || !gjson.ValidBytes(body) {
		return nil
	}
	var decoded any
	if err := json.Unmarshal(body, &decoded); err != nil {
		return nil
	}
	var out []openAIImagePointerInfo
	walkOpenAIImageInlineAssets(decoded, strings.TrimSpace(fallbackPrompt), &out)
	return out
}

func walkOpenAIImageInlineAssets(node any, prompt string, out *[]openAIImagePointerInfo) {
	switch value := node.(type) {
	case map[string]any:
		localPrompt := prompt
		for _, key := range []string{"revised_prompt", "image_gen_title", "prompt"} {
			if v, ok := value[key].(string); ok && strings.TrimSpace(v) != "" {
				localPrompt = strings.TrimSpace(v)
				break
			}
		}
		item := openAIImagePointerInfo{
			Prompt:      localPrompt,
			Pointer:     firstNonEmptyString(value["asset_pointer"], value["pointer"]),
			DownloadURL: firstNonEmptyString(value["download_url"], value["url"], value["image_url"]),
			B64JSON:     firstNonEmptyString(value["b64_json"], value["base64"], value["image_base64"]),
			MimeType:    firstNonEmptyString(value["mime_type"], value["mimeType"], value["content_type"]),
		}
		switch {
		case strings.HasPrefix(strings.TrimSpace(item.Pointer), "file-service://"),
			strings.HasPrefix(strings.TrimSpace(item.Pointer), "sediment://"),
			isLikelyOpenAIImageDownloadURL(item.DownloadURL),
			normalizeOpenAIImageBase64(item.B64JSON) != "":
			*out = append(*out, item)
		}
		for _, child := range value {
			walkOpenAIImageInlineAssets(child, localPrompt, out)
		}
	case []any:
		for _, child := range value {
			walkOpenAIImageInlineAssets(child, prompt, out)
		}
	}
}

func firstNonEmptyString(values ...any) string {
	for _, value := range values {
		if s, ok := value.(string); ok && strings.TrimSpace(s) != "" {
			return strings.TrimSpace(s)
		}
	}
	return ""
}

func isLikelyOpenAIImageDownloadURL(raw string) bool {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return false
	}
	if strings.HasPrefix(strings.ToLower(raw), "data:image/") {
		return true
	}
	if !strings.HasPrefix(strings.ToLower(raw), "http://") && !strings.HasPrefix(strings.ToLower(raw), "https://") {
		return false
	}
	lower := strings.ToLower(raw)
	return strings.Contains(lower, "/download") ||
		strings.Contains(lower, ".png") ||
		strings.Contains(lower, ".jpg") ||
		strings.Contains(lower, ".jpeg") ||
		strings.Contains(lower, ".webp")
}

func fetchOpenAIImageDownloadURL(
	ctx context.Context,
	client *req.Client,
	headers http.Header,
	conversationID string,
	pointer string,
	errorBodyReadLimit int64,
) (string, error) {
	url := ""
	allowConversationRetry := false
	switch {
	case strings.HasPrefix(pointer, "file-service://"):
		fileID := strings.TrimPrefix(pointer, "file-service://")
		url = fmt.Sprintf("%s/%s/download", openAIChatGPTFilesURL, fileID)
	case strings.HasPrefix(pointer, "sediment://"):
		attachmentID := strings.TrimPrefix(pointer, "sediment://")
		url = fmt.Sprintf("https://chatgpt.com/backend-api/conversation/%s/attachment/%s/download", conversationID, attachmentID)
		allowConversationRetry = true
	default:
		return "", fmt.Errorf("unsupported image pointer: %s", pointer)
	}

	var lastErr error
	for attempt := 0; attempt < 8; attempt++ {
		var result struct {
			DownloadURL string `json:"download_url"`
		}
		resp, err := client.R().
			SetContext(ctx).
			SetHeaders(headerToMap(headers)).
			SetSuccessResult(&result).
			Get(url)
		if err != nil {
			lastErr = err
		} else if resp.IsSuccessState() && strings.TrimSpace(result.DownloadURL) != "" {
			return strings.TrimSpace(result.DownloadURL), nil
		} else {
			statusErr := newOpenAIImageStatusError(resp, "fetch image download url failed", errorBodyReadLimit)
			if !allowConversationRetry || !isOpenAIImageTransientConversationNotFoundError(statusErr) {
				return "", statusErr
			}
			lastErr = statusErr
		}
		if attempt == 7 {
			break
		}
		timer := time.NewTimer(750 * time.Millisecond)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return "", ctx.Err()
		case <-timer.C:
		}
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("fetch image download url failed")
	}
	return "", lastErr
}

func downloadOpenAIImageBytes(ctx context.Context, client *req.Client, headers http.Header, downloadURL string, errorBodyReadLimit int64) ([]byte, error) {
	request := client.R().
		SetContext(ctx).
		DisableAutoReadResponse()

	if strings.HasPrefix(downloadURL, openAIChatGPTStartURL) {
		downloadHeaders := cloneHTTPHeader(headers)
		downloadHeaders.Set("Accept", "image/*,*/*;q=0.8")
		downloadHeaders.Del("Content-Type")
		request.SetHeaders(headerToMap(downloadHeaders))
	} else {
		userAgent := strings.TrimSpace(headers.Get("User-Agent"))
		if userAgent == "" {
			userAgent = openAIImageBackendUserAgent
		}
		request.SetHeader("User-Agent", userAgent)
	}

	resp, err := request.Get(downloadURL)
	if err != nil {
		return nil, err
	}
	defer func() {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
	}()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, newOpenAIImageStatusError(resp, "download image bytes failed", errorBodyReadLimit)
	}
	return io.ReadAll(io.LimitReader(resp.Body, openAIImageMaxDownloadBytes))
}

type openAIImageStatusError struct {
	StatusCode      int
	Message         string
	ResponseBody    []byte
	ResponseHeaders http.Header
	RequestID       string
	URL             string
}

func (e *openAIImageStatusError) Error() string {
	if e == nil {
		return "openai image backend request failed"
	}
	if e.Message != "" {
		return e.Message
	}
	if e.StatusCode > 0 {
		return fmt.Sprintf("openai image backend request failed: status %d", e.StatusCode)
	}
	return "openai image backend request failed"
}

func newOpenAIImageStatusError(resp *req.Response, fallback string, errorBodyReadLimit int64) error {
	if resp == nil {
		if strings.TrimSpace(fallback) == "" {
			fallback = "openai image backend request failed"
		}
		return fmt.Errorf("%s", fallback)
	}

	statusCode := resp.StatusCode
	headers := http.Header(nil)
	requestID := ""
	requestURL := ""
	body := []byte(nil)

	if resp.Response != nil {
		headers = resp.Header.Clone()
		requestID = strings.TrimSpace(resp.Header.Get("x-request-id"))
		if resp.Request != nil && resp.Request.URL != nil {
			requestURL = resp.Request.URL.String()
		}
		if resp.Body != nil {
			if errorBodyReadLimit <= 0 {
				errorBodyReadLimit = openAIUpstreamErrorBodyReadLimit
			}
			body, _ = io.ReadAll(io.LimitReader(resp.Body, errorBodyReadLimit))
			_ = resp.Body.Close()
		}
	}

	message := sanitizeUpstreamErrorMessage(extractUpstreamErrorMessage(body))
	if message == "" {
		prefix := strings.TrimSpace(fallback)
		if prefix == "" {
			prefix = "openai image backend request failed"
		}
		message = fmt.Sprintf("%s: status %d", prefix, statusCode)
	}

	return &openAIImageStatusError{
		StatusCode:      statusCode,
		Message:         message,
		ResponseBody:    body,
		ResponseHeaders: headers,
		RequestID:       requestID,
		URL:             requestURL,
	}
}

func isOpenAIImageTransientConversationNotFoundError(err error) bool {
	statusErr, ok := err.(*openAIImageStatusError)
	if !ok || statusErr == nil || statusErr.StatusCode != http.StatusNotFound {
		return false
	}
	msg := strings.ToLower(strings.TrimSpace(statusErr.Message))
	if strings.Contains(msg, "conversation_not_found") {
		return true
	}
	if strings.Contains(msg, "conversation") && strings.Contains(msg, "not found") {
		return true
	}
	bodyMsg := strings.ToLower(strings.TrimSpace(extractUpstreamErrorMessage(statusErr.ResponseBody)))
	if strings.Contains(bodyMsg, "conversation_not_found") {
		return true
	}
	return strings.Contains(bodyMsg, "conversation") && strings.Contains(bodyMsg, "not found")
}

func cloneHTTPHeader(src http.Header) http.Header {
	dst := make(http.Header, len(src))
	for key, values := range src {
		copied := make([]string, len(values))
		copy(copied, values)
		dst[key] = copied
	}
	return dst
}

func headerToMap(header http.Header) map[string]string {
	if len(header) == 0 {
		return nil
	}
	result := make(map[string]string, len(header))
	for key, values := range header {
		if len(values) == 0 {
			continue
		}
		result[key] = values[0]
	}
	return result
}

func dedupeStrings(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	return out
}

// Image generation may continue long enough to incur upstream costs after the
// client disconnects. Keep its bounded billing drain aligned with image idle
// configuration, while preserving a safety limit if idle checks are disabled.
func (s *OpenAIGatewayService) openAIImageDrainTimeout() time.Duration {
	if timeout := s.openAIImageStreamDataInterval(); timeout > 0 {
		return timeout
	}
	return 900 * time.Second
}
