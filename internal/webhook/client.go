package webhook

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/fratuci-labs/mirrortap/internal/config"
)

// Sign computes "sha256=<hmac-sha256-hex>" for rawBody using secret.
func Sign(secret string, rawBody []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(rawBody)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

// VerifySignature validates X-Hub-Signature-256 in constant time.
func VerifySignature(secret string, rawBody []byte, headerVal string) bool {
	if strings.TrimSpace(secret) == "" {
		return true
	}
	got := strings.ToLower(strings.TrimSpace(headerVal))
	expected := Sign(secret, rawBody)
	return hmac.Equal([]byte(got), []byte(expected))
}

// DeliveryResult describes a single HTTP POST attempt to the webhook target.
type DeliveryResult struct {
	StatusCode int
	Latency    time.Duration
	BodySample string
	Err        error
}

// Retryable reports whether the failed delivery should be retried with backoff.
func (r DeliveryResult) Retryable() bool {
	if r.Err == nil && r.StatusCode >= 200 && r.StatusCode < 300 {
		return false
	}
	if r.StatusCode == 0 {
		return true // network / timeout error
	}
	return r.StatusCode == http.StatusTooManyRequests ||
		r.StatusCode == http.StatusRequestTimeout ||
		r.StatusCode >= 500
}

// Client delivers signed JSON payloads to configured webhook endpoints.
type Client struct {
	userAgent  string
	httpClient *http.Client
}

// NewClient constructs a webhook HTTP client.
func NewClient(version string) *Client {
	if strings.TrimSpace(version) == "" {
		version = "dev"
	}
	return &Client{
		userAgent: "mirrortap/" + version,
		httpClient: &http.Client{
			Timeout: 15 * time.Second,
		},
	}
}

// Post sends a single JSON event payload with HMAC-SHA256, optional Bearer auth, and Idempotency-Key.
func (c *Client) Post(ctx context.Context, target config.WebhookConfig, idempotencyKey string, payload []byte) DeliveryResult {
	targetURL := strings.TrimSpace(target.URL)
	if targetURL == "" {
		return DeliveryResult{Err: errors.New("webhook: destination URL is empty")}
	}
	reqCtx, cancel := context.WithTimeout(ctx, target.EffectiveTimeout())
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, targetURL, bytes.NewReader(payload))
	if err != nil {
		return DeliveryResult{Err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", c.userAgent)
	if strings.TrimSpace(idempotencyKey) != "" {
		req.Header.Set("Idempotency-Key", strings.TrimSpace(idempotencyKey))
	}
	if secret := strings.TrimSpace(target.Secret); secret != "" {
		req.Header.Set("X-Hub-Signature-256", Sign(secret, payload))
		if target.ShouldSendBearerAuth() {
			req.Header.Set("Authorization", "Bearer "+secret)
		}
	}

	start := time.Now()
	resp, err := c.httpClient.Do(req)
	latency := time.Since(start)
	if err != nil {
		return DeliveryResult{Latency: latency, Err: err}
	}
	defer resp.Body.Close()

	sample, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	res := DeliveryResult{
		StatusCode: resp.StatusCode,
		Latency:    latency,
		BodySample: strings.TrimSpace(string(sample)),
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		res.Err = fmt.Errorf("webhook http %d: %s", resp.StatusCode, res.BodySample)
	}
	return res
}
