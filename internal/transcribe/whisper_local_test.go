package transcribe

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fratuci-labs/mirrortap/internal/config"
)

func TestWhisperModelManagerDownloadVerifySelectDelete(t *testing.T) {
	modelPayload := make([]byte, 1_100_000)
	for i := range modelPayload {
		modelPayload[i] = byte(i % 251)
	}
	modelSum := sha256.Sum256(modelPayload)
	modelHex := hex.EncodeToString(modelSum[:])

	vadPayload := make([]byte, 64_000)
	for i := range vadPayload {
		vadPayload[i] = byte((i * 7) % 251)
	}
	vadSum := sha256.Sum256(vadPayload)
	vadHex := hex.EncodeToString(vadSum[:])

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/vad.bin":
			_, _ = w.Write(vadPayload)
		case "/base.bin":
			_, _ = w.Write(modelPayload)
		case "/bad.bin":
			_, _ = w.Write([]byte("corrupted-model-bytes"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	var reloaded atomic.Int32
	mgr := NewWhisperModelManager(dir, "", func() { reloaded.Add(1) })
	mgr.vadURL = srv.URL + "/vad.bin"
	mgr.vadSHA = vadHex
	mgr.catalog = []WhisperModelEntry{
		{
			ID:             "small-q5_1",
			Name:           "Small Test",
			Filename:       "ggml-small-q5_1.bin",
			SizeMB:         1,
			DownloadURL:    srv.URL + "/base.bin",
			ExpectedSHA256: modelHex,
		},
		{
			ID:             "tampered",
			Name:           "Tampered",
			Filename:       "ggml-tampered.bin",
			SizeMB:         1,
			DownloadURL:    srv.URL + "/bad.bin",
			ExpectedSHA256: modelHex,
		},
	}

	// Initially nothing installed
	st := mgr.Status()
	if st.ActiveModelID != "" || st.VADReady {
		t.Fatalf("expected clean state initially, got %+v", st)
	}

	// Download valid small-q5_1 model + VAD automatically via EnsureDefaultModelDownload
	mgr.EnsureDefaultModelDownload()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		cur := mgr.Status()
		if !cur.Download.InProgress && cur.Download.ProgressPct == 100 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	st = mgr.Status()
	if st.Download.Error != "" {
		t.Fatalf("unexpected download error: %s", st.Download.Error)
	}
	if !st.VADReady || st.ActiveModelID != "small-q5_1" {
		t.Fatalf("expected VADReady & active small-q5_1, got %+v", st)
	}
	if reloaded.Load() == 0 {
		t.Fatalf("expected onReload callback after download")
	}

	// Tampered model must fail SHA-256 check and leave no file behind
	if err := mgr.StartDownload("tampered"); err != nil {
		t.Fatalf("StartDownload tampered failed to kick off: %v", err)
	}
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		cur := mgr.Status()
		if !cur.Download.InProgress && cur.Download.Error != "" {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	st = mgr.Status()
	if !strings.Contains(st.Download.Error, "SHA-256") {
		t.Fatalf("expected SHA-256 error, got %q", st.Download.Error)
	}
	if mgr.FindInstalledModelPath("ggml-tampered.bin") != "" {
		t.Fatalf("tampered model file must not be kept")
	}

	// Delete installed model
	if err := mgr.DeleteModel("small-q5_1"); err != nil {
		t.Fatalf("DeleteModel failed: %v", err)
	}
	st = mgr.Status()
	if st.ActiveModelID != "" {
		t.Fatalf("expected no active model after delete, got %q", st.ActiveModelID)
	}
}

func TestLocalWhisperViaLoopbackBridge(t *testing.T) {
	// Fake whisper-server returning verbose_json with one real segment and one hallucination segment
	whisperSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/inference" {
			w.WriteHeader(http.StatusOK)
			return
		}
		resp := whisperVerboseResponse{
			Text: "fallback",
			Segments: []whisperVerboseSegment{
				{Text: "Olá mundo,", NoSpeechProb: 0.05, AvgLogprob: -0.2},
				{Text: "alucinação ruído", NoSpeechProb: 0.85, AvgLogprob: -1.4},
				{Text: "teste concluído.", NoSpeechProb: 0.1, AvgLogprob: -0.3},
			},
		}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer whisperSrv.Close()

	const wantToken = "secret-bridge-tok"
	var gotDecode, gotEnsure, gotTouch atomic.Int32

	// Fake Android loopback bridge
	bridgeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-MirrorTap-Bridge-Token") != wantToken {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/decode-wav":
			gotDecode.Add(1)
			var req struct {
				InputPath  string `json:"input_path"`
				OutputPath string `json:"output_path"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			// Write a synthetic valid 1s 16kHz mono WAV (> minUsefulWavBytes)
			wav := make([]byte, 44+32000)
			copy(wav[0:4], "RIFF")
			copy(wav[8:12], "WAVE")
			if err := os.WriteFile(req.OutputPath, wav, 0o600); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "pcm_bytes": 32000})
		case "/ensure-whisper":
			gotEnsure.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "whisper_url": whisperSrv.URL})
		case "/touch-whisper", "/stop-whisper":
			gotTouch.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer bridgeSrv.Close()

	t.Setenv("MIRRORTAP_WHISPER_BRIDGE_URL", bridgeSrv.URL)
	t.Setenv("MIRRORTAP_WHISPER_BRIDGE_TOKEN", wantToken)

	dir := t.TempDir()
	modelDir := filepath.Join(dir, "models")
	_ = os.MkdirAll(modelDir, 0o750)
	// Place dummy small-q5_1 model file (>1MB)
	dummy := make([]byte, 1_050_000)
	_ = os.WriteFile(filepath.Join(modelDir, "ggml-small-q5_1.bin"), dummy, 0o600)

	mgr := NewWhisperModelManager(dir, "", nil)
	engine := NewLocalWhisperEngine(mgr)
	defer engine.Close()

	tr, err := NewWithEngine(config.TranscriptionConfig{
		Enabled:  true,
		Provider: config.TranscribeProviderWhisperLocal,
		Language: "pt",
	}, engine)
	if err != nil {
		t.Fatalf("NewWithEngine failed: %v", err)
	}

	res, err := tr.Transcribe(context.Background(), []byte("OggS-fake-opus"), "audio/ogg; codecs=opus", "voice.ogg")
	if err != nil {
		t.Fatalf("Transcribe failed: %v", err)
	}
	if res.Text != "Olá mundo, teste concluído." {
		t.Fatalf("unexpected filtered transcript: %q", res.Text)
	}
	if res.Provider != config.TranscribeProviderWhisperLocal || res.Model != "small-q5_1" {
		t.Fatalf("unexpected metadata: %+v", res)
	}
	if gotDecode.Load() != 1 || gotEnsure.Load() != 1 || gotTouch.Load() < 1 {
		t.Fatalf("expected bridge lifecycle calls decode=%d ensure=%d touch=%d", gotDecode.Load(), gotEnsure.Load(), gotTouch.Load())
	}
}

func TestDynamicAudioCtxAndNoiseCleanup(t *testing.T) {
	// 2s audio -> (2+6)*50 = 400 -> clamped to 512
	if got := computeDynamicAudioCtx(44 + 2*32000); got != 512 {
		t.Fatalf("expected 512 for 2s audio, got %d", got)
	}
	// 25s audio -> full 30s window (0)
	if got := computeDynamicAudioCtx(44 + 25*32000); got != 0 {
		t.Fatalf("expected 0 for 25s audio, got %d", got)
	}
	if got := cleanWhisperTranscript("  [BLANK_AUDIO]  "); got != "" {
		t.Fatalf("expected noise marker stripped, got %q", got)
	}
	if got := cleanWhisperTranscript("  Bom   dia! "); got != "Bom dia!" {
		t.Fatalf("unexpected normalized text: %q", got)
	}
}
