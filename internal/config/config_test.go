package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/fratuci-labs/mirrortap/internal/event"
)

func TestLoadYAMLAndEnvOverrides(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "mirrortap.yaml")
	yamlData := `
listen: "127.0.0.1:8787"
data_dir: "` + dir + `"
webhook:
  url: "https://example.com/hook"
  secret: "topsecret123"
delivery:
  mode: "passthrough"
media:
  enable_audio_relay: true
  ttl_sec: 300
channels:
  - id: ch_main
    driver: whatsapp
    enabled: true
    filters:
      ignore_groups: true
`
	if err := os.WriteFile(cfgPath, []byte(yamlData), 0o600); err != nil {
		t.Fatalf("write yaml: %v", err)
	}

	t.Setenv("MIRRORTAP_WEBHOOK_URL", "https://override.example.com/hook")
	t.Setenv("MIRRORTAP_REDACT_SECRETS", "false")

	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Webhook.URL != "https://override.example.com/hook" {
		t.Fatalf("expected env override webhook url, got %q", cfg.Webhook.URL)
	}
	if cfg.Delivery.Mode != DeliveryModePassthrough {
		t.Fatalf("expected passthrough mode, got %q", cfg.Delivery.Mode)
	}
	if cfg.Redaction.IsEnabled() {
		t.Fatal("expected redaction disabled via env")
	}
	if len(cfg.Channels) != 1 || !cfg.Channels[0].Filters.ShouldIgnoreGroups() {
		t.Fatalf("unexpected channel config: %+v", cfg.Channels)
	}
	// When enable_audio_relay=true and zero_media.enabled is unset, effective zero_media is false
	zmEnabled, _, _ := cfg.EffectiveZeroMedia(cfg.Channels[0])
	if zmEnabled {
		t.Fatal("expected zero_media=false when audio relay is enabled and zero_media is unset")
	}
}

func TestDefaultConfigZeroDiskAndVoiceBase64(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.Delivery.Mode != DeliveryModePassthrough {
		t.Fatalf("expected default delivery.mode=%q, got %q", DeliveryModePassthrough, cfg.Delivery.Mode)
	}
	if !cfg.Media.ShouldSendVoiceBase64() {
		t.Fatal("expected default send_voice_base64=true")
	}
	if !cfg.Media.ShouldVoiceOnly() {
		t.Fatal("expected default voice_only=true")
	}
	if cfg.Media.EffectiveMaxBytes() != 5<<20 {
		t.Fatalf("expected default max_bytes=5 MiB, got %d", cfg.Media.EffectiveMaxBytes())
	}
	if cfg.Media.EnableAudioRelay {
		t.Fatal("expected default enable_audio_relay=false")
	}
	zm, _, _ := cfg.EffectiveZeroMedia(ChannelConfig{ID: "ch1", Driver: DriverWhatsApp})
	if zm {
		t.Fatal("expected EffectiveZeroMedia=false by default while send_voice_base64=true")
	}
}

func TestLoopbackEnforcement(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Listen = "0.0.0.0:8787"
	if err := cfg.NormalizeAndValidate(); err == nil {
		t.Fatal("expected error binding to 0.0.0.0 without AllowRemote")
	}
	cfg.AllowRemote = true
	if err := cfg.NormalizeAndValidate(); err != nil {
		t.Fatalf("expected 0.0.0.0 allowed with AllowRemote=true, got: %v", err)
	}
}

func TestEffectiveOverrides(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Webhook.URL = "https://global.example.com"
	cfg.Webhook.Secret = "global-secret"
	ch := ChannelConfig{
		ID:     "ch_email",
		Driver: DriverIMAP,
		Webhook: &WebhookConfig{
			URL: "https://email.example.com",
		},
		ZeroMedia: &ZeroMediaConfig{
			Enabled: event.BoolPtr(true),
		},
	}
	wh := cfg.EffectiveWebhook(ch)
	if wh.URL != "https://email.example.com" || wh.Secret != "global-secret" {
		t.Fatalf("unexpected effective webhook: %+v", wh)
	}
	zm, strip, _ := cfg.EffectiveZeroMedia(ch)
	if !zm || !strip {
		t.Fatalf("expected zero media enabled + strip attachments, got zm=%v strip=%v", zm, strip)
	}
	if cfg.EffectiveMediaToken() != "global-secret" {
		t.Fatalf("expected media token fallback to webhook secret")
	}
}
