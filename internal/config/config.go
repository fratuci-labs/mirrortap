package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/fratuci-labs/mirrortap/internal/event"
)

// Driver identifiers supported by mirrortap.
const (
	DriverWhatsApp = "whatsapp"
	DriverTelegram = "telegram"
	DriverDiscord  = "discord"
	DriverSlack    = "slack"
	DriverIMAP     = "imap"
)

// Delivery modes supported by mirrortap.
const (
	DeliveryModeOutbox      = "outbox"
	DeliveryModePassthrough = "passthrough"
)

// Transcription providers & dispatch modes.
const (
	TranscribeProviderWhisperLocal = "whisper_local"
	TranscribeProviderOpenAI       = "openai_compatible"
	TranscribeProviderCommand      = "command"

	TranscribeDispatchAsync = "async"
	TranscribeDispatchSync  = "sync"

	TranscribeModeFillBody  = "fill_body"
	TranscribeModeFieldOnly = "field_only"
)

// DisclaimerText is the mandatory transparency and zero-liability notice shown in CLI, UI, and documentation.
const DisclaimerText = "mirrortap is an independent, unofficial open-source read-only utility provided \"AS IS\" with no affiliation or endorsement from Meta/WhatsApp, Telegram, Discord, or Slack. Unofficial multi-device/userbot connectors may violate platform Terms of Service and can result in account or number banning. The authors and contributors assume NO liability or responsibility for account bans, blocks, or any direct/indirect damages or losses; you use this software strictly at your own risk."

// WebhookConfig configures outgoing HTTP webhook delivery.
type WebhookConfig struct {
	URL            string `json:"url" yaml:"url"`
	Secret         string `json:"secret,omitempty" yaml:"secret,omitempty"`
	SendBearerAuth *bool  `json:"send_bearer_auth,omitempty" yaml:"send_bearer_auth,omitempty"`
	TimeoutSec     int    `json:"timeout_sec,omitempty" yaml:"timeout_sec,omitempty"`
}

// ShouldSendBearerAuth defaults to true when a webhook secret is configured.
func (w WebhookConfig) ShouldSendBearerAuth() bool {
	return w.SendBearerAuth == nil || *w.SendBearerAuth
}

// EffectiveTimeout returns the HTTP timeout (default 15s).
func (w WebhookConfig) EffectiveTimeout() time.Duration {
	if w.TimeoutSec <= 0 {
		return 15 * time.Second
	}
	return time.Duration(w.TimeoutSec) * time.Second
}

// DeliveryConfig controls webhook dispatch mode and retry parameters.
type DeliveryConfig struct {
	Mode             string `json:"mode,omitempty" yaml:"mode,omitempty"`                             // "outbox" (default) | "passthrough"
	DeleteOnDelivery *bool  `json:"delete_on_delivery,omitempty" yaml:"delete_on_delivery,omitempty"` // default true: keeps SQLite clean after 2xx
	Workers          int    `json:"workers,omitempty" yaml:"workers,omitempty"`
	MaxAttempts      int    `json:"max_attempts,omitempty" yaml:"max_attempts,omitempty"`
	BaseBackoffSec   int    `json:"base_backoff_sec,omitempty" yaml:"base_backoff_sec,omitempty"`
	MaxBackoffSec    int    `json:"max_backoff_sec,omitempty" yaml:"max_backoff_sec,omitempty"`
}

// ShouldDeleteOnDelivery defaults to true so outbox remains an ephemeral delivery buffer, not a message store.
func (d DeliveryConfig) ShouldDeleteOnDelivery() bool {
	return d.DeleteOnDelivery == nil || *d.DeleteOnDelivery
}

// MediaConfig configures in-RAM voice-note Base64 delivery and the optional local ephemeral audio relay.
type MediaConfig struct {
	EnableAudioRelay bool   `json:"enable_audio_relay" yaml:"enable_audio_relay"`
	SendVoiceBase64  *bool  `json:"send_voice_base64,omitempty" yaml:"send_voice_base64,omitempty"`
	VoiceOnly        *bool  `json:"voice_only,omitempty" yaml:"voice_only,omitempty"`
	TTLSec           int    `json:"ttl_sec,omitempty" yaml:"ttl_sec,omitempty"`
	MaxBytes         int64  `json:"max_bytes,omitempty" yaml:"max_bytes,omitempty"`
	TempDir          string `json:"temp_dir,omitempty" yaml:"temp_dir,omitempty"`
	BaseURL          string `json:"base_url,omitempty" yaml:"base_url,omitempty"`
	Token            string `json:"token,omitempty" yaml:"token,omitempty"`
}

// ShouldSendVoiceBase64 defaults to true (inline RAM-only Base64 delivery for voice notes).
func (m MediaConfig) ShouldSendVoiceBase64() bool {
	return m.SendVoiceBase64 == nil || *m.SendVoiceBase64
}

// ShouldVoiceOnly defaults to true (strictly native PTT / voice notes, skipping music/file attachments).
func (m MediaConfig) ShouldVoiceOnly() bool {
	return m.VoiceOnly == nil || *m.VoiceOnly
}

// EffectiveTTL returns the ephemeral audio relay TTL (default 10m).
func (m MediaConfig) EffectiveTTL() time.Duration {
	if m.TTLSec <= 0 {
		return 10 * time.Minute
	}
	return time.Duration(m.TTLSec) * time.Second
}

// EffectiveMaxBytes returns the per-audio byte cap (default 5 MiB, sufficient for >30m of Opus voice).
func (m MediaConfig) EffectiveMaxBytes() int64 {
	if m.MaxBytes <= 0 {
		return 5 << 20
	}
	return m.MaxBytes
}

// ZeroMediaConfig enforces zero-media webhook output (no audio URLs, optional attachment stripping).
type ZeroMediaConfig struct {
	Enabled                *bool `json:"enabled,omitempty" yaml:"enabled,omitempty"`
	StripAttachments       *bool `json:"strip_attachments,omitempty" yaml:"strip_attachments,omitempty"`
	PlaceholderOnEmptyBody bool  `json:"placeholder_on_empty_body,omitempty" yaml:"placeholder_on_empty_body,omitempty"`
}

// ShouldStripAttachments defaults to true when ZeroMedia is active.
func (z ZeroMediaConfig) ShouldStripAttachments() bool {
	return z.StripAttachments == nil || *z.StripAttachments
}

// TranscriptionConfig configures optional speech-to-text transcription for audio/voice notes.
type TranscriptionConfig struct {
	Enabled      bool     `json:"enabled" yaml:"enabled"`
	Provider     string   `json:"provider,omitempty" yaml:"provider,omitempty"`           // "whisper_local" | "openai_compatible" | "command"
	DispatchMode string   `json:"dispatch_mode,omitempty" yaml:"dispatch_mode,omitempty"` // "async" (default) | "sync"
	EndpointURL  string   `json:"endpoint_url,omitempty" yaml:"endpoint_url,omitempty"`
	APIKey       string   `json:"api_key,omitempty" yaml:"api_key,omitempty"`
	Model        string   `json:"model,omitempty" yaml:"model,omitempty"`
	Language     string   `json:"language,omitempty" yaml:"language,omitempty"`
	Command      []string `json:"command,omitempty" yaml:"command,omitempty"`
	ModelDir     string   `json:"model_dir,omitempty" yaml:"model_dir,omitempty"`
	IdleSec      int      `json:"idle_sec,omitempty" yaml:"idle_sec,omitempty"`
	Threads      int      `json:"threads,omitempty" yaml:"threads,omitempty"`
	TimeoutSec   int      `json:"timeout_sec,omitempty" yaml:"timeout_sec,omitempty"`
	MaxBytes     int64    `json:"max_bytes,omitempty" yaml:"max_bytes,omitempty"`
	Mode         string   `json:"mode,omitempty" yaml:"mode,omitempty"` // "fill_body" | "field_only"
	EmitOnError  *bool    `json:"emit_on_error,omitempty" yaml:"emit_on_error,omitempty"`
}

// EffectiveDispatchMode defaults to "async".
func (t TranscriptionConfig) EffectiveDispatchMode() string {
	if strings.EqualFold(strings.TrimSpace(t.DispatchMode), TranscribeDispatchSync) {
		return TranscribeDispatchSync
	}
	return TranscribeDispatchAsync
}

// EffectiveMode defaults to "fill_body".
func (t TranscriptionConfig) EffectiveMode() string {
	if strings.EqualFold(strings.TrimSpace(t.Mode), TranscribeModeFieldOnly) {
		return TranscribeModeFieldOnly
	}
	return TranscribeModeFillBody
}

// EffectiveTimeout defaults to 60s.
func (t TranscriptionConfig) EffectiveTimeout() time.Duration {
	if t.TimeoutSec <= 0 {
		return 60 * time.Second
	}
	return time.Duration(t.TimeoutSec) * time.Second
}

// EffectiveMaxBytes defaults to 25 MiB.
func (t TranscriptionConfig) EffectiveMaxBytes() int64 {
	if t.MaxBytes <= 0 {
		return 25 << 20
	}
	return t.MaxBytes
}

// ShouldEmitOnError defaults to true (emits failed status event in async mode so consumers do not wait forever).
func (t TranscriptionConfig) ShouldEmitOnError() bool {
	return t.EmitOnError == nil || *t.EmitOnError
}

// CustomRedactRule allows users to define additional pure-regex secret/credential patterns.
type CustomRedactRule struct {
	Name        string `json:"name" yaml:"name"`
	Pattern     string `json:"pattern" yaml:"pattern"`
	Replacement string `json:"replacement,omitempty" yaml:"replacement,omitempty"`
}

// RedactionConfig controls optional pure-regex password and credential masking.
type RedactionConfig struct {
	Enabled       *bool              `json:"enabled,omitempty" yaml:"enabled,omitempty"`
	Replacement   string             `json:"replacement,omitempty" yaml:"replacement,omitempty"`
	DisabledRules []string           `json:"disabled_rules,omitempty" yaml:"disabled_rules,omitempty"`
	EnableOTPRule bool               `json:"enable_otp_rule,omitempty" yaml:"enable_otp_rule,omitempty"`
	CustomRules   []CustomRedactRule `json:"custom_rules,omitempty" yaml:"custom_rules,omitempty"`
}

// IsEnabled defaults to true so passwords and credentials are masked out-of-the-box unless disabled.
func (r RedactionConfig) IsEnabled() bool {
	return r.Enabled == nil || *r.Enabled
}

// ChannelCredentials holds read-only transport credentials for any supported channel driver.
type ChannelCredentials struct {
	PhoneHint       string `json:"phone_hint,omitempty" yaml:"phone_hint,omitempty"`
	TelegramAppID   int    `json:"telegram_app_id,omitempty" yaml:"telegram_app_id,omitempty"`
	TelegramAppHash string `json:"telegram_app_hash,omitempty" yaml:"telegram_app_hash,omitempty"`
	BotToken        string `json:"bot_token,omitempty" yaml:"bot_token,omitempty"`
	AppToken        string `json:"app_token,omitempty" yaml:"app_token,omitempty"` // Slack Socket Mode xapp- token
	APIBaseURL      string `json:"api_base_url,omitempty" yaml:"api_base_url,omitempty"`
	GatewayURL      string `json:"gateway_url,omitempty" yaml:"gateway_url,omitempty"`
	UseGateway      *bool  `json:"use_gateway,omitempty" yaml:"use_gateway,omitempty"`
	PollIntervalSec int    `json:"poll_interval_sec,omitempty" yaml:"poll_interval_sec,omitempty"`
	IMAPHost        string `json:"imap_host,omitempty" yaml:"imap_host,omitempty"`
	IMAPPort        int    `json:"imap_port,omitempty" yaml:"imap_port,omitempty"`
	IMAPTLS         *bool  `json:"imap_tls,omitempty" yaml:"imap_tls,omitempty"`
	IMAPUsername    string `json:"imap_username,omitempty" yaml:"imap_username,omitempty"`
	IMAPPassword    string `json:"imap_password,omitempty" yaml:"imap_password,omitempty"`
	IMAPOAuthToken  string `json:"imap_oauth_token,omitempty" yaml:"imap_oauth_token,omitempty"`
}

// ShouldUseGateway defaults to true for Discord/Slack when tokens support realtime mode.
func (c ChannelCredentials) ShouldUseGateway() bool {
	return c.UseGateway == nil || *c.UseGateway
}

// ShouldUseIMAPTLS defaults to true (port 993).
func (c ChannelCredentials) ShouldUseIMAPTLS() bool {
	return c.IMAPTLS == nil || *c.IMAPTLS
}

// Redacted returns a copy with secrets masked for safe display in API/UI/logs.
func (c ChannelCredentials) Redacted() ChannelCredentials {
	out := c
	if out.TelegramAppHash != "" {
		out.TelegramAppHash = MaskSecret(out.TelegramAppHash)
	}
	if out.BotToken != "" {
		out.BotToken = MaskSecret(out.BotToken)
	}
	if out.AppToken != "" {
		out.AppToken = MaskSecret(out.AppToken)
	}
	if out.IMAPPassword != "" {
		out.IMAPPassword = "••••••••"
	}
	if out.IMAPOAuthToken != "" {
		out.IMAPOAuthToken = MaskSecret(out.IMAPOAuthToken)
	}
	return out
}

// MaskSecret hides the middle of a secret token.
func MaskSecret(s string) string {
	s = strings.TrimSpace(s)
	if len(s) <= 6 {
		return "••••••"
	}
	return s[:3] + "••••" + s[len(s)-3:]
}

// ChannelConfig configures a single monitored read-only channel.
type ChannelConfig struct {
	ID            string               `json:"id" yaml:"id"`
	Label         string               `json:"label,omitempty" yaml:"label,omitempty"`
	Driver        string               `json:"driver" yaml:"driver"`
	Enabled       bool                 `json:"enabled" yaml:"enabled"`
	Webhook       *WebhookConfig       `json:"webhook,omitempty" yaml:"webhook,omitempty"`
	ZeroMedia     *ZeroMediaConfig     `json:"zero_media,omitempty" yaml:"zero_media,omitempty"`
	Transcription *TranscriptionConfig `json:"transcription,omitempty" yaml:"transcription,omitempty"`
	Redaction     *RedactionConfig     `json:"redaction,omitempty" yaml:"redaction,omitempty"`
	Filters       event.FilterConfig   `json:"filters,omitempty" yaml:"filters,omitempty"`
	Credentials   ChannelCredentials   `json:"credentials,omitempty" yaml:"credentials,omitempty"`
}

// ChannelType maps the channel driver to the unified webhook channel_type value.
func (c ChannelConfig) ChannelType() event.ChannelType {
	switch strings.ToLower(strings.TrimSpace(c.Driver)) {
	case DriverWhatsApp:
		return event.ChannelWhatsApp
	case DriverTelegram, "telegram_userbot":
		return event.ChannelTelegram
	case DriverDiscord:
		return event.ChannelDiscord
	case DriverSlack:
		return event.ChannelSlack
	case DriverIMAP:
		return event.ChannelEmail
	default:
		return ""
	}
}

// Redacted returns a safe copy of ChannelConfig for API responses.
func (c ChannelConfig) Redacted() ChannelConfig {
	out := c
	out.Credentials = c.Credentials.Redacted()
	if c.Webhook != nil {
		cp := *c.Webhook
		if cp.Secret != "" {
			cp.Secret = MaskSecret(cp.Secret)
		}
		out.Webhook = &cp
	}
	if c.Transcription != nil {
		cp := *c.Transcription
		if cp.APIKey != "" {
			cp.APIKey = MaskSecret(cp.APIKey)
		}
		out.Transcription = &cp
	}
	return out
}

// Config is the root configuration for mirrortap.
type Config struct {
	Listen        string              `json:"listen" yaml:"listen"`
	AllowRemote   bool                `json:"allow_remote,omitempty" yaml:"allow_remote,omitempty"`
	NoUI          bool                `json:"no_ui,omitempty" yaml:"no_ui,omitempty"`
	DataDir       string              `json:"data_dir" yaml:"data_dir"`
	DNSServers    []string            `json:"dns_servers,omitempty" yaml:"dns_servers,omitempty"`
	DNSFile       string              `json:"dns_file,omitempty" yaml:"dns_file,omitempty"`
	Webhook       WebhookConfig       `json:"webhook" yaml:"webhook"`
	Delivery      DeliveryConfig      `json:"delivery" yaml:"delivery"`
	Media         MediaConfig         `json:"media" yaml:"media"`
	ZeroMedia     ZeroMediaConfig     `json:"zero_media" yaml:"zero_media"`
	Transcription TranscriptionConfig `json:"transcription" yaml:"transcription"`
	Redaction     RedactionConfig     `json:"redaction" yaml:"redaction"`
	Channels      []ChannelConfig     `json:"channels,omitempty" yaml:"channels,omitempty"`
}

// DefaultConfig returns safe, ready-to-run defaults.
func DefaultConfig() Config {
	return Config{
		Listen:  "127.0.0.1:8787",
		DataDir: "./data",
		Webhook: WebhookConfig{
			SendBearerAuth: event.BoolPtr(true),
			TimeoutSec:     15,
		},
		Delivery: DeliveryConfig{
			Mode:             DeliveryModePassthrough,
			DeleteOnDelivery: event.BoolPtr(true),
			Workers:          4,
			MaxAttempts:      12,
			BaseBackoffSec:   2,
			MaxBackoffSec:    300,
		},
		Media: MediaConfig{
			EnableAudioRelay: false,
			SendVoiceBase64:  event.BoolPtr(true),
			VoiceOnly:        event.BoolPtr(true),
			TTLSec:           600,
			MaxBytes:         5 << 20,
		},
		ZeroMedia: ZeroMediaConfig{
			StripAttachments: event.BoolPtr(true),
		},
		Transcription: TranscriptionConfig{
			Enabled:      false,
			Provider:     TranscribeProviderWhisperLocal,
			DispatchMode: TranscribeDispatchAsync,
			Model:        "whisper-1",
			TimeoutSec:   60,
			MaxBytes:     25 << 20,
			Mode:         TranscribeModeFillBody,
			EmitOnError:  event.BoolPtr(true),
		},
		Redaction: RedactionConfig{
			Enabled:     event.BoolPtr(true),
			Replacement: "[REDACTED:{{rule}}]",
		},
	}
}

// Load reads a YAML or JSON configuration file and applies defaults and env overrides.
func Load(path string) (Config, error) {
	cfg := DefaultConfig()
	if strings.TrimSpace(path) != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return Config{}, fmt.Errorf("config: read %q: %w", path, err)
		}
		ext := strings.ToLower(filepath.Ext(path))
		if ext == ".json" {
			if err := json.Unmarshal(raw, &cfg); err != nil {
				return Config{}, fmt.Errorf("config: parse json %q: %w", path, err)
			}
		} else {
			if err := yaml.Unmarshal(raw, &cfg); err != nil {
				return Config{}, fmt.Errorf("config: parse yaml %q: %w", path, err)
			}
		}
	}
	cfg.ApplyEnv()
	if err := cfg.NormalizeAndValidate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// ApplyEnv overlays MIRRORTAP_* environment variables onto Config.
func (c *Config) ApplyEnv() {
	if v := strings.TrimSpace(os.Getenv("MIRRORTAP_LISTEN")); v != "" {
		c.Listen = v
	}
	if v, ok := envBool("MIRRORTAP_ALLOW_REMOTE"); ok {
		c.AllowRemote = v
	}
	if v, ok := envBool("MIRRORTAP_NO_UI"); ok {
		c.NoUI = v
	}
	if v := strings.TrimSpace(os.Getenv("MIRRORTAP_DATA_DIR")); v != "" {
		c.DataDir = v
	}
	if v := strings.TrimSpace(os.Getenv("MIRRORTAP_DNS_SERVERS")); v != "" {
		c.DNSServers = strings.Split(v, ",")
	}
	if v := strings.TrimSpace(os.Getenv("MIRRORTAP_DNS_FILE")); v != "" {
		c.DNSFile = v
	}
	if v := strings.TrimSpace(os.Getenv("MIRRORTAP_WEBHOOK_URL")); v != "" {
		c.Webhook.URL = v
	}
	if v := strings.TrimSpace(os.Getenv("MIRRORTAP_WEBHOOK_SECRET")); v != "" {
		c.Webhook.Secret = v
	}
	if v, ok := envBool("MIRRORTAP_WEBHOOK_BEARER"); ok {
		c.Webhook.SendBearerAuth = event.BoolPtr(v)
	}
	if v := strings.TrimSpace(os.Getenv("MIRRORTAP_DELIVERY_MODE")); v != "" {
		c.Delivery.Mode = v
	}
	if v, ok := envBool("MIRRORTAP_OUTBOX_DELETE_ON_DELIVERY"); ok {
		c.Delivery.DeleteOnDelivery = event.BoolPtr(v)
	}
	if v, ok := envBool("MIRRORTAP_ENABLE_AUDIO_RELAY"); ok {
		c.Media.EnableAudioRelay = v
	}
	if v, ok := envBool("MIRRORTAP_SEND_VOICE_BASE64"); ok {
		c.Media.SendVoiceBase64 = event.BoolPtr(v)
	}
	if v, ok := envBool("MIRRORTAP_VOICE_ONLY"); ok {
		c.Media.VoiceOnly = event.BoolPtr(v)
	}
	if v, ok := envInt("MIRRORTAP_MEDIA_TTL_SEC"); ok && v > 0 {
		c.Media.TTLSec = v
	}
	if v, ok := envInt("MIRRORTAP_MEDIA_MAX_MB"); ok && v > 0 {
		c.Media.MaxBytes = int64(v) << 20
	}
	if v := strings.TrimSpace(os.Getenv("MIRRORTAP_MEDIA_TEMP_DIR")); v != "" {
		c.Media.TempDir = v
	}
	if v := strings.TrimSpace(os.Getenv("MIRRORTAP_MEDIA_BASE_URL")); v != "" {
		c.Media.BaseURL = v
	}
	if v := strings.TrimSpace(os.Getenv("MIRRORTAP_MEDIA_TOKEN")); v != "" {
		c.Media.Token = v
	}
	if v, ok := envBool("MIRRORTAP_ZERO_MEDIA_OUTPUT"); ok {
		c.ZeroMedia.Enabled = event.BoolPtr(v)
	}
	if v, ok := envBool("MIRRORTAP_ZERO_MEDIA_STRIP_ATTACHMENTS"); ok {
		c.ZeroMedia.StripAttachments = event.BoolPtr(v)
	}
	if v, ok := envBool("MIRRORTAP_TRANSCRIPTION_ENABLED"); ok {
		c.Transcription.Enabled = v
	}
	if v := strings.TrimSpace(os.Getenv("MIRRORTAP_TRANSCRIPTION_PROVIDER")); v != "" {
		c.Transcription.Provider = v
	}
	if v := strings.TrimSpace(os.Getenv("MIRRORTAP_TRANSCRIPTION_DISPATCH_MODE")); v != "" {
		c.Transcription.DispatchMode = v
	}
	if v := strings.TrimSpace(os.Getenv("MIRRORTAP_TRANSCRIPTION_ENDPOINT")); v != "" {
		c.Transcription.EndpointURL = v
	}
	if v := strings.TrimSpace(os.Getenv("MIRRORTAP_TRANSCRIPTION_API_KEY")); v != "" {
		c.Transcription.APIKey = v
	}
	if v := strings.TrimSpace(os.Getenv("MIRRORTAP_TRANSCRIPTION_MODEL")); v != "" {
		c.Transcription.Model = v
	}
	if v := strings.TrimSpace(os.Getenv("MIRRORTAP_TRANSCRIPTION_LANGUAGE")); v != "" {
		c.Transcription.Language = v
	}
	if v := strings.TrimSpace(os.Getenv("MIRRORTAP_WHISPER_MODEL_DIR")); v != "" {
		c.Transcription.ModelDir = v
	}
	if v, ok := envInt("MIRRORTAP_WHISPER_IDLE_SEC"); ok && v > 0 {
		c.Transcription.IdleSec = v
	}
	if v, ok := envInt("MIRRORTAP_WHISPER_THREADS"); ok && v > 0 {
		c.Transcription.Threads = v
	}
	if v, ok := envBool("MIRRORTAP_REDACT_SECRETS"); ok {
		c.Redaction.Enabled = event.BoolPtr(v)
	}
	if v, ok := envBool("MIRRORTAP_REDACT_OTP"); ok {
		c.Redaction.EnableOTPRule = v
	}
}

var channelIDRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_\-]{0,63}$`)

// ValidateChannel normalizes and validates a single ChannelConfig.
func ValidateChannel(ch *ChannelConfig) error {
	ch.ID = strings.TrimSpace(ch.ID)
	ch.Driver = strings.ToLower(strings.TrimSpace(ch.Driver))
	if ch.Driver == "telegram_userbot" {
		ch.Driver = DriverTelegram
	}
	ch.Label = strings.TrimSpace(ch.Label)
	if ch.ID == "" || !channelIDRe.MatchString(ch.ID) {
		return fmt.Errorf("config: invalid channel id %q (must match [a-zA-Z0-9][a-zA-Z0-9_-]{0,63})", ch.ID)
	}
	if ch.ChannelType() == "" {
		return fmt.Errorf("config: unsupported driver %q for channel %q", ch.Driver, ch.ID)
	}
	if ch.Label == "" {
		ch.Label = fmt.Sprintf("%s (%s)", ch.ID, ch.Driver)
	}
	if ch.Driver == DriverIMAP {
		if len(ch.Filters.Folders) == 0 {
			ch.Filters.Folders = []string{"INBOX"}
		}
		ch.Credentials.IMAPHost = strings.TrimSpace(ch.Credentials.IMAPHost)
		ch.Credentials.IMAPUsername = strings.TrimSpace(ch.Credentials.IMAPUsername)
	}
	if ch.Driver == DriverTelegram {
		if ch.Credentials.TelegramAppID <= 0 {
			if envID, ok := envInt("MIRRORTAP_TELEGRAM_API_ID"); ok && envID > 0 {
				ch.Credentials.TelegramAppID = envID
			}
		}
		if strings.TrimSpace(ch.Credentials.TelegramAppHash) == "" {
			if envHash := strings.TrimSpace(os.Getenv("MIRRORTAP_TELEGRAM_API_HASH")); envHash != "" {
				ch.Credentials.TelegramAppHash = envHash
			}
		}
	}
	// If user specified AllowedGroups without explicitly disabling CaptureGroups, ensure groups are enabled.
	if len(ch.Filters.AllowedGroups) > 0 && ch.Filters.CaptureGroups == nil {
		ch.Filters.CaptureGroups = event.BoolPtr(true)
	}
	return nil
}

// NormalizeAndValidate normalizes defaults and checks invariants across Config.
func (c *Config) NormalizeAndValidate() error {
	if strings.TrimSpace(c.Listen) == "" {
		c.Listen = "127.0.0.1:8787"
	}
	if !c.AllowRemote && !IsLoopbackListen(c.Listen) {
		return fmt.Errorf("config: refusing to listen on non-loopback address %q without --allow-remote", c.Listen)
	}
	if strings.TrimSpace(c.DataDir) == "" {
		c.DataDir = "./data"
	}
	c.Delivery.Mode = strings.ToLower(strings.TrimSpace(c.Delivery.Mode))
	if c.Delivery.Mode == "" {
		c.Delivery.Mode = DeliveryModePassthrough
	}
	if c.Delivery.Mode != DeliveryModeOutbox && c.Delivery.Mode != DeliveryModePassthrough {
		return fmt.Errorf("config: invalid delivery.mode %q (expected %q or %q)", c.Delivery.Mode, DeliveryModeOutbox, DeliveryModePassthrough)
	}
	if c.Delivery.Workers <= 0 {
		c.Delivery.Workers = 4
	}
	if c.Delivery.MaxAttempts <= 0 {
		c.Delivery.MaxAttempts = 12
	}
	if c.Delivery.BaseBackoffSec <= 0 {
		c.Delivery.BaseBackoffSec = 2
	}
	if c.Delivery.MaxBackoffSec <= 0 {
		c.Delivery.MaxBackoffSec = 300
	}
	if c.Media.TTLSec <= 0 {
		c.Media.TTLSec = 600
	}
	if c.Media.MaxBytes <= 0 {
		c.Media.MaxBytes = 5 << 20
	}
	if strings.TrimSpace(c.Transcription.Provider) == "" {
		c.Transcription.Provider = TranscribeProviderWhisperLocal
	}
	if strings.TrimSpace(c.Redaction.Replacement) == "" {
		c.Redaction.Replacement = "[REDACTED:{{rule}}]"
	}
	for _, r := range c.Redaction.CustomRules {
		if strings.TrimSpace(r.Pattern) == "" {
			return errors.New("config: redaction custom_rule pattern cannot be empty")
		}
		if _, err := regexp.Compile(r.Pattern); err != nil {
			return fmt.Errorf("config: invalid redaction custom_rule %q: %w", r.Name, err)
		}
	}

	seen := make(map[string]bool, len(c.Channels))
	for i := range c.Channels {
		if err := ValidateChannel(&c.Channels[i]); err != nil {
			return err
		}
		if seen[c.Channels[i].ID] {
			return fmt.Errorf("config: duplicate channel id %q", c.Channels[i].ID)
		}
		seen[c.Channels[i].ID] = true
	}
	return nil
}

// EffectiveWebhook resolves channel override merged over global WebhookConfig.
func (c Config) EffectiveWebhook(ch ChannelConfig) WebhookConfig {
	out := c.Webhook
	if ch.Webhook != nil {
		if strings.TrimSpace(ch.Webhook.URL) != "" {
			out.URL = strings.TrimSpace(ch.Webhook.URL)
		}
		if strings.TrimSpace(ch.Webhook.Secret) != "" {
			out.Secret = strings.TrimSpace(ch.Webhook.Secret)
		}
		if ch.Webhook.SendBearerAuth != nil {
			out.SendBearerAuth = ch.Webhook.SendBearerAuth
		}
		if ch.Webhook.TimeoutSec > 0 {
			out.TimeoutSec = ch.Webhook.TimeoutSec
		}
	}
	return out
}

// EffectiveZeroMedia resolves whether zero-media output applies to ch.
// When ZeroMedia.Enabled is unset, zero-media is false whenever SendVoiceBase64 or EnableAudioRelay is active.
func (c Config) EffectiveZeroMedia(ch ChannelConfig) (enabled bool, stripAttachments bool, placeholder bool) {
	zm := c.ZeroMedia
	if ch.ZeroMedia != nil {
		if ch.ZeroMedia.Enabled != nil {
			zm.Enabled = ch.ZeroMedia.Enabled
		}
		if ch.ZeroMedia.StripAttachments != nil {
			zm.StripAttachments = ch.ZeroMedia.StripAttachments
		}
		if ch.ZeroMedia.PlaceholderOnEmptyBody {
			zm.PlaceholderOnEmptyBody = true
		}
	}
	if zm.Enabled != nil {
		enabled = *zm.Enabled
	} else {
		enabled = !c.Media.EnableAudioRelay && !c.Media.ShouldSendVoiceBase64()
	}
	return enabled, zm.ShouldStripAttachments(), zm.PlaceholderOnEmptyBody
}

// EffectiveTranscription resolves channel override over global TranscriptionConfig.
func (c Config) EffectiveTranscription(ch ChannelConfig) TranscriptionConfig {
	if ch.Transcription != nil {
		out := c.Transcription
		out.Enabled = ch.Transcription.Enabled
		if ch.Transcription.Provider != "" {
			out.Provider = ch.Transcription.Provider
		}
		if ch.Transcription.DispatchMode != "" {
			out.DispatchMode = ch.Transcription.DispatchMode
		}
		if ch.Transcription.EndpointURL != "" {
			out.EndpointURL = ch.Transcription.EndpointURL
		}
		if ch.Transcription.APIKey != "" {
			out.APIKey = ch.Transcription.APIKey
		}
		if ch.Transcription.Model != "" {
			out.Model = ch.Transcription.Model
		}
		if ch.Transcription.Language != "" {
			out.Language = ch.Transcription.Language
		}
		if len(ch.Transcription.Command) > 0 {
			out.Command = ch.Transcription.Command
		}
		if ch.Transcription.ModelDir != "" {
			out.ModelDir = ch.Transcription.ModelDir
		}
		if ch.Transcription.IdleSec > 0 {
			out.IdleSec = ch.Transcription.IdleSec
		}
		if ch.Transcription.Threads > 0 {
			out.Threads = ch.Transcription.Threads
		}
		if ch.Transcription.TimeoutSec > 0 {
			out.TimeoutSec = ch.Transcription.TimeoutSec
		}
		if ch.Transcription.MaxBytes > 0 {
			out.MaxBytes = ch.Transcription.MaxBytes
		}
		if ch.Transcription.Mode != "" {
			out.Mode = ch.Transcription.Mode
		}
		if ch.Transcription.EmitOnError != nil {
			out.EmitOnError = ch.Transcription.EmitOnError
		}
		return out
	}
	return c.Transcription
}

// EffectiveRedaction resolves channel override over global RedactionConfig.
func (c Config) EffectiveRedaction(ch ChannelConfig) RedactionConfig {
	if ch.Redaction == nil {
		return c.Redaction
	}
	out := c.Redaction
	if ch.Redaction.Enabled != nil {
		out.Enabled = ch.Redaction.Enabled
	}
	if ch.Redaction.Replacement != "" {
		out.Replacement = ch.Redaction.Replacement
	}
	if len(ch.Redaction.DisabledRules) > 0 {
		out.DisabledRules = ch.Redaction.DisabledRules
	}
	if ch.Redaction.EnableOTPRule {
		out.EnableOTPRule = true
	}
	if len(ch.Redaction.CustomRules) > 0 {
		out.CustomRules = append(append([]CustomRedactRule(nil), out.CustomRules...), ch.Redaction.CustomRules...)
	}
	return out
}

// EffectiveMediaToken returns media.token if set, falling back to webhook.secret.
func (c Config) EffectiveMediaToken() string {
	if t := strings.TrimSpace(c.Media.Token); t != "" {
		return t
	}
	return strings.TrimSpace(c.Webhook.Secret)
}

// EffectiveMediaBaseURL returns the base HTTP URL for ephemeral media relay links.
func (c Config) EffectiveMediaBaseURL() string {
	if u := strings.TrimRight(strings.TrimSpace(c.Media.BaseURL), "/"); u != "" {
		return u
	}
	addr := strings.TrimSpace(c.Listen)
	if addr == "" {
		addr = "127.0.0.1:8787"
	}
	if strings.HasPrefix(addr, ":") {
		addr = "127.0.0.1" + addr
	}
	return "http://" + addr
}

// IsLoopbackListen verifies that listenAddr binds strictly to a loopback interface.
func IsLoopbackListen(listenAddr string) bool {
	host, _, err := net.SplitHostPort(strings.TrimSpace(listenAddr))
	if err != nil {
		return false
	}
	host = strings.TrimSpace(host)
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func envBool(key string) (bool, bool) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return false, false
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, false
	}
	return b, true
}

func envInt(key string) (int, bool) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return 0, false
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, false
	}
	return n, true
}
