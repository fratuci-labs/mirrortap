package redact

import (
	"strings"
	"testing"

	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/event"
)

func TestRedactBuiltInSecretsAndPasswords(t *testing.T) {
	cfg := config.DefaultConfig().Redaction
	cfg.EnableOTPRule = true
	r, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	cases := []struct {
		name     string
		in       string
		mustHide string
		mustKeep string
	}{
		{
			name:     "portuguese password prose",
			in:       "Oi, minha senha do wifi é: S3nh@SuperForte99",
			mustHide: "S3nh@SuperForte99",
			mustKeep: "minha senha do wifi é:",
		},
		{
			name:     "json api key",
			in:       `{"api_key": "my_secret_value_abc", "user": "alice"}`,
			mustHide: "my_secret_value_abc",
			mustKeep: `"user": "alice"`,
		},
		{
			name:     "url credentials",
			in:       "connect to postgres://admin:Sup3rSecretDB@db.internal:5432/prod",
			mustHide: "Sup3rSecretDB",
			mustKeep: "postgres://admin:",
		},
		{
			name:     "bearer header",
			in:       "Authorization: Bearer tok_abcdef0123456789xyz",
			mustHide: "tok_abcdef0123456789xyz",
			mustKeep: "Authorization: Bearer",
		},
		{
			name:     "jwt",
			in:       "token eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFUP0THsR8U ok",
			mustHide: "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9",
			mustKeep: "ok",
		},
		{
			name:     "aws and github keys",
			in:       "aws AKIAIOSFODNN7EXAMPLE and gh ghp_1234567890abcdefghijklmnopqrstuvwxyz",
			mustHide: "AKIAIOSFODNN7EXAMPLE",
			mustKeep: "aws ",
		},
		{
			name:     "pem private key",
			in:       "key:\n-----BEGIN RSA PRIVATE KEY-----\nMIIEpAIBAAKCAQEA1234567890\n-----END RSA PRIVATE KEY-----\ndone",
			mustHide: "MIIEpAIBAAKCAQEA1234567890",
			mustKeep: "done",
		},
		{
			name:     "env secret line",
			in:       "DB_PASSWORD=my_env_pass_99\nAPP_PORT=8080",
			mustHide: "my_env_pass_99",
			mustKeep: "APP_PORT=8080",
		},
		{
			name:     "otp code when enabled",
			in:       "Seu código de verificação: 482910 não compartilhe",
			mustHide: "482910",
			mustKeep: "não compartilhe",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := r.RedactText(tc.in)
			if !res.Redacted {
				t.Fatalf("expected redaction for %q", tc.in)
			}
			if strings.Contains(res.Text, tc.mustHide) {
				t.Fatalf("secret %q leaked in %q", tc.mustHide, res.Text)
			}
			if tc.mustKeep != "" && !strings.Contains(res.Text, tc.mustKeep) {
				t.Fatalf("expected context %q preserved in %q", tc.mustKeep, res.Text)
			}
		})
	}
}

func TestRedactConfigurableAndCustomRules(t *testing.T) {
	// Disabled redactor leaves text untouched.
	disabledCfg := config.RedactionConfig{Enabled: event.BoolPtr(false)}
	rOff, err := New(disabledCfg)
	if err != nil {
		t.Fatalf("New disabled: %v", err)
	}
	if got := rOff.RedactText("senha: 123456"); got.Redacted || got.Text != "senha: 123456" {
		t.Fatalf("expected untouched text when disabled, got %+v", got)
	}

	// Custom regex + disabled built-in rule.
	cfg := config.RedactionConfig{
		Enabled:       event.BoolPtr(true),
		DisabledRules: []string{"password_kv"},
		CustomRules: []config.CustomRedactRule{
			{Name: "internal_pin", Pattern: `\bPIN-[0-9]{6}\b`, Replacement: "[MASKED_PIN]"},
		},
	}
	rCustom, err := New(cfg)
	if err != nil {
		t.Fatalf("New custom: %v", err)
	}
	evt := event.Event{
		Subject:    "Acesso PIN-123456",
		BodyText:   "senha: aberta mas PIN-654321 oculto",
		Transcript: "meu código é PIN-999999",
	}
	if !rCustom.RedactEvent(&evt) {
		t.Fatal("expected event redacted")
	}
	if !strings.Contains(evt.BodyText, "aberta") {
		t.Fatalf("expected password_kv disabled, got %q", evt.BodyText)
	}
	if strings.Contains(evt.BodyText, "654321") || strings.Contains(evt.Subject, "123456") || strings.Contains(evt.Transcript, "999999") {
		t.Fatalf("expected custom rule applied across all text fields: %+v", evt)
	}
}
