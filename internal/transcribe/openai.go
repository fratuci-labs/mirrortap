package transcribe

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"strings"

	"github.com/fratuci-labs/mirrortap/internal/config"
)

// OpenAICompatible calls any OpenAI-compatible /v1/audio/transcriptions HTTP endpoint
// (OpenAI Whisper, Groq Whisper, whisper.cpp server, faster-whisper-server, LocalAI, etc.).
type OpenAICompatible struct {
	cfg    config.TranscriptionConfig
	client *http.Client
}

// NewOpenAICompatible creates a pure-Go HTTP speech-to-text transcriber.
func NewOpenAICompatible(cfg config.TranscriptionConfig) *OpenAICompatible {
	return &OpenAICompatible{
		cfg: cfg,
		client: &http.Client{
			Timeout: cfg.EffectiveTimeout(),
		},
	}
}

// Transcribe uploads transient audio bytes via multipart/form-data and parses the transcript text.
func (o *OpenAICompatible) Transcribe(ctx context.Context, audio []byte, mimeType, fileName string) (Result, error) {
	if len(audio) == 0 {
		return Result{}, errors.New("transcribe: empty audio payload")
	}
	if maxB := o.cfg.EffectiveMaxBytes(); maxB > 0 && int64(len(audio)) > maxB {
		return Result{}, fmt.Errorf("transcribe: audio size %d exceeds max_bytes %d", len(audio), maxB)
	}
	endpoint := strings.TrimSpace(o.cfg.EndpointURL)
	if endpoint == "" {
		endpoint = "https://api.openai.com/v1/audio/transcriptions"
	}
	model := strings.TrimSpace(o.cfg.Model)
	if model == "" {
		model = "whisper-1"
	}
	if strings.TrimSpace(fileName) == "" {
		fileName = "audio" + inferAudioExt(mimeType, "")
	}

	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	fw, err := mw.CreateFormFile("file", fileName)
	if err != nil {
		return Result{}, err
	}
	if _, err := fw.Write(audio); err != nil {
		return Result{}, err
	}
	_ = mw.WriteField("model", model)
	_ = mw.WriteField("response_format", "verbose_json")
	if lang := strings.TrimSpace(o.cfg.Language); lang != "" {
		_ = mw.WriteField("language", lang)
	}
	if err := mw.Close(); err != nil {
		return Result{}, err
	}

	reqCtx, cancel := context.WithTimeout(ctx, o.cfg.EffectiveTimeout())
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, &body)
	if err != nil {
		return Result{}, err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	if key := strings.TrimSpace(o.cfg.APIKey); key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}

	resp, err := o.client.Do(req)
	if err != nil {
		return Result{}, err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return Result{}, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := strings.TrimSpace(string(raw))
		if len(msg) > 256 {
			msg = msg[:256]
		}
		return Result{}, fmt.Errorf("transcribe: http %d: %s", resp.StatusCode, msg)
	}

	var parsed struct {
		Text     string `json:"text"`
		Language string `json:"language"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		// Some local servers return plain text when response_format is ignored.
		txt := strings.TrimSpace(string(raw))
		if txt == "" {
			return Result{}, fmt.Errorf("transcribe: parse response: %w", err)
		}
		parsed.Text = txt
	}

	return Result{
		Text:     strings.TrimSpace(parsed.Text),
		Language: strings.TrimSpace(parsed.Language),
		Provider: config.TranscribeProviderOpenAI,
		Model:    model,
	}, nil
}
