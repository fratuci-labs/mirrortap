package transcribe

import (
	"context"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"

	"github.com/fratuci-labs/mirrortap/internal/config"
)

func TestOpenAICompatibleTranscriber(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-key" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if err := r.ParseMultipartForm(1 << 20); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if r.FormValue("model") != "whisper-1" || r.FormValue("language") != "pt" {
			http.Error(w, "unexpected form fields", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"text":"Olá, tudo bem?","language":"pt"}`))
	}))
	defer srv.Close()

	tr, err := New(config.TranscriptionConfig{
		Enabled:     true,
		Provider:    config.TranscribeProviderOpenAI,
		EndpointURL: srv.URL,
		APIKey:      "test-key",
		Model:       "whisper-1",
		Language:    "pt",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	res, err := tr.Transcribe(context.Background(), []byte("OggS-fake-audio"), "audio/ogg; codecs=opus", "voice.ogg")
	if err != nil {
		t.Fatalf("Transcribe: %v", err)
	}
	if res.Text != "Olá, tudo bem?" || res.Language != "pt" {
		t.Fatalf("unexpected transcript result: %+v", res)
	}
}

func TestCommandTranscriber(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses /bin/sh on unix")
	}
	tr, err := New(config.TranscriptionConfig{
		Enabled:  true,
		Provider: config.TranscribeProviderCommand,
		Command:  []string{"/bin/sh", "-c", `cat "$1" | tr 'a-z' 'A-Z'`, "--", "{{file}}"},
		Model:    "local-cli",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	res, err := tr.Transcribe(context.Background(), []byte("hello world"), "audio/wav", "test.wav")
	if err != nil {
		t.Fatalf("Transcribe: %v", err)
	}
	if strings.TrimSpace(res.Text) != "HELLO WORLD" {
		t.Fatalf("unexpected output: %q", res.Text)
	}
}
