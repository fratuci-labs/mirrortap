package transcribe

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"mime/multipart"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/fratuci-labs/mirrortap/internal/config"
)

const (
	// 16 kHz mono 16-bit PCM = 32,000 bytes/s (+44 bytes WAV header). <0.30s is silence/accidental tap.
	minUsefulWavBytes = 44 + 9600
	defaultIdleSec    = 300
)

// LocalWhisperEngine manages on-demand local whisper-server execution (both Android loopback bridge and Desktop).
// It keeps zero permanent audio on disk and automatically hibernates whisper-server after idle timeout to free RAM.
type LocalWhisperEngine struct {
	models      *WhisperModelManager
	bridgeURL   string
	bridgeToken string
	httpClient  *http.Client

	mu           sync.Mutex
	desktopProc  *exec.Cmd
	desktopPort  int
	desktopKey   string
	desktopTouch time.Time
	desktopBusy  time.Time
	idleTimeout  time.Duration
	reaperStop   chan struct{}
	reaperOnce   sync.Once
}

// NewLocalWhisperEngine creates a reusable local Whisper runtime bound to models.
func NewLocalWhisperEngine(models *WhisperModelManager) *LocalWhisperEngine {
	e := &LocalWhisperEngine{
		models:      models,
		bridgeURL:   strings.TrimRight(strings.TrimSpace(os.Getenv("MIRRORTAP_WHISPER_BRIDGE_URL")), "/"),
		bridgeToken: strings.TrimSpace(os.Getenv("MIRRORTAP_WHISPER_BRIDGE_TOKEN")),
		httpClient:  &http.Client{Timeout: 180 * time.Second},
		idleTimeout: defaultIdleSec * time.Second,
		reaperStop:  make(chan struct{}),
	}
	return e
}

// Close shuts down any running local whisper-server (bridge or desktop) and stops the idle reaper.
func (e *LocalWhisperEngine) Close() error {
	if e == nil {
		return nil
	}
	e.reaperOnce.Do(func() { close(e.reaperStop) })
	e.StopServer()
	return nil
}

// StopServer hibernates the local whisper-server immediately (e.g., when switching models).
func (e *LocalWhisperEngine) StopServer() {
	if e == nil {
		return
	}
	if e.bridgeURL != "" {
		e.stopWhisperBridge()
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.stopDesktopLocked()
}

// TranscriberFor returns a Transcriber bound to this engine and cfg.
func (e *LocalWhisperEngine) TranscriberFor(cfg config.TranscriptionConfig) Transcriber {
	return &localWhisperTranscriber{engine: e, cfg: cfg}
}

type localWhisperTranscriber struct {
	engine *LocalWhisperEngine
	cfg    config.TranscriptionConfig
}

func (t *localWhisperTranscriber) Transcribe(ctx context.Context, audio []byte, mimeType, fileName string) (Result, error) {
	if len(audio) == 0 {
		return Result{}, errors.New("whisper_local: empty audio payload")
	}
	if t.engine == nil || t.engine.models == nil {
		return Result{}, errors.New("whisper_local: model manager not initialized")
	}
	if t.cfg.EffectiveMaxBytes() > 0 && int64(len(audio)) > t.cfg.EffectiveMaxBytes() {
		return Result{}, fmt.Errorf("whisper_local: audio exceeds max_bytes (%d > %d)", len(audio), t.cfg.EffectiveMaxBytes())
	}

	modelPath, modelID := t.engine.models.ResolveActiveModelPath(t.cfg.Model)
	if modelPath == "" {
		t.engine.models.EnsureDefaultModelDownload()
		return Result{}, errors.New("whisper_local: modelo small-q5_1 (181 MB) ainda está sendo baixado sob demanda; aguarde a conclusão na aba Saída")
	}
	vadPath := t.engine.models.ResolveVADModelPath()

	lang := strings.TrimSpace(t.cfg.Language)
	if lang == "" {
		lang = strings.TrimSpace(os.Getenv("MIRRORTAP_WHISPER_LANG"))
	}
	if lang == "" {
		lang = "auto"
	}
	threads := t.cfg.Threads
	if threads <= 0 {
		threads = runtime.NumCPU() / 2
		if threads < 1 {
			threads = 1
		}
		if threads > 4 {
			threads = 4
		}
	}
	idleSec := t.cfg.IdleSec
	if idleSec <= 0 {
		idleSec = defaultIdleSec
	}

	tmpDir, err := os.MkdirTemp("", "mirrortap-whisper-*")
	if err != nil {
		return Result{}, err
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	ext := inferAudioExt(mimeType, fileName)
	inPath := filepath.Join(tmpDir, "input"+ext)
	if err := os.WriteFile(inPath, audio, 0o600); err != nil {
		return Result{}, err
	}
	wavPath := filepath.Join(tmpDir, "audio16k.wav")

	execCtx, cancel := context.WithTimeout(ctx, maxDuration(t.cfg.EffectiveTimeout(), 180*time.Second))
	defer cancel()

	// 1. Decode to 16 kHz mono WAV (Android loopback bridge OR desktop ffmpeg/afconvert).
	if t.engine.bridgeURL != "" {
		if err := t.engine.decodeWavViaBridge(execCtx, inPath, wavPath); err != nil {
			return Result{}, err
		}
	} else {
		if err := decodeToWav16kDesktop(execCtx, inPath, wavPath, mimeType); err != nil {
			return Result{}, err
		}
	}

	fi, err := os.Stat(wavPath)
	if err != nil {
		return Result{}, err
	}
	if fi.Size() < minUsefulWavBytes {
		return Result{Text: "", Language: lang, Provider: config.TranscribeProviderWhisperLocal, Model: modelID}, nil
	}

	audioCtx := computeDynamicAudioCtx(fi.Size())

	// 2. Run local Whisper inference.
	var text string
	if t.engine.bridgeURL != "" {
		text, err = t.engine.inferViaBridge(execCtx, wavPath, modelPath, vadPath, lang, threads, idleSec, audioCtx)
	} else {
		text, err = t.engine.inferDesktop(execCtx, wavPath, modelPath, vadPath, lang, threads, idleSec, audioCtx)
	}
	if err != nil {
		return Result{}, err
	}

	return Result{
		Text:     cleanWhisperTranscript(text),
		Language: lang,
		Provider: config.TranscribeProviderWhisperLocal,
		Model:    modelID,
	}, nil
}

func (e *LocalWhisperEngine) inferViaBridge(
	ctx context.Context,
	wavPath, modelPath, vadPath, lang string,
	threads, idleSec, audioCtx int,
) (string, error) {
	whisperURL, err := e.ensureWhisperBridge(ctx, modelPath, vadPath, lang, threads, idleSec)
	if err != nil {
		return "", err
	}
	defer e.touchWhisperBridge()

	txt, err := e.callWhisperInference(ctx, whisperURL, wavPath, lang, audioCtx)
	if err != nil {
		// One retry in case the native whisper-server exited between /ensure-whisper and /inference.
		e.stopWhisperBridge()
		if retryURL, rErr := e.ensureWhisperBridge(ctx, modelPath, vadPath, lang, threads, idleSec); rErr == nil {
			txt, err = e.callWhisperInference(ctx, retryURL, wavPath, lang, audioCtx)
		}
		if err != nil {
			return "", err
		}
	}
	return txt, nil
}

func (e *LocalWhisperEngine) inferDesktop(
	ctx context.Context,
	wavPath, modelPath, vadPath, lang string,
	threads, idleSec, audioCtx int,
) (string, error) {
	if serverBin := findDesktopWhisperServer(); serverBin != "" {
		whisperURL, err := e.ensureDesktopServer(ctx, serverBin, modelPath, vadPath, lang, threads, idleSec)
		if err != nil {
			return "", err
		}
		defer e.touchDesktopServer()

		txt, err := e.callWhisperInference(ctx, whisperURL, wavPath, lang, audioCtx)
		if err != nil {
			e.mu.Lock()
			e.stopDesktopLocked()
			e.mu.Unlock()
			if retryURL, rErr := e.ensureDesktopServer(ctx, serverBin, modelPath, vadPath, lang, threads, idleSec); rErr == nil {
				txt, err = e.callWhisperInference(ctx, retryURL, wavPath, lang, audioCtx)
			}
			if err != nil {
				return "", err
			}
		}
		return txt, nil
	}

	if cliBin := findDesktopWhisperCLI(); cliBin != "" {
		return runDesktopWhisperCLI(ctx, cliBin, wavPath, modelPath, vadPath, lang, threads)
	}
	return "", errors.New("whisper_local: neither whisper-server nor whisper-cli found in PATH")
}

func (e *LocalWhisperEngine) ensureDesktopServer(
	ctx context.Context,
	serverBin, modelPath, vadPath, lang string,
	threads, idleSec int,
) (string, error) {
	key := fmt.Sprintf("%s|%s|%s|%d", modelPath, vadPath, lang, threads)

	e.mu.Lock()
	e.idleTimeout = time.Duration(idleSec) * time.Second
	now := time.Now()
	e.desktopTouch = now
	e.desktopBusy = now.Add(180 * time.Second)
	if e.desktopProc != nil && e.desktopProc.Process != nil && e.desktopPort > 0 && e.desktopKey == key {
		port := e.desktopPort
		e.mu.Unlock()
		if isLoopbackHTTPAlive(port) {
			return fmt.Sprintf("http://127.0.0.1:%d", port), nil
		}
		e.mu.Lock()
	}

	e.stopDesktopLocked()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		e.desktopBusy = time.Time{}
		e.mu.Unlock()
		return "", err
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	args := []string{
		"-m", modelPath,
		"-l", lang,
		"--host", "127.0.0.1",
		"--port", strconv.Itoa(port),
		"-t", strconv.Itoa(threads),
		"-bo", "1",
	}
	if vadPath != "" {
		args = append(args, "--vad", "--vad-model", vadPath)
	}

	cmd := exec.Command(serverBin, args...)
	var stderrBuf bytes.Buffer
	cmd.Stdout = io.Discard
	cmd.Stderr = &limitedBuffer{buf: &stderrBuf, max: 4096}
	if err := cmd.Start(); err != nil {
		e.desktopBusy = time.Time{}
		e.mu.Unlock()
		return "", fmt.Errorf("whisper_local: failed to start whisper-server: %w", err)
	}

	e.desktopProc = cmd
	e.desktopPort = port
	e.desktopKey = key
	go func(c *exec.Cmd) { _ = c.Wait() }(cmd)
	e.startDesktopReaperLocked()
	e.mu.Unlock()

	deadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			e.StopServer()
			return "", ctx.Err()
		}
		if isLoopbackHTTPAlive(port) {
			return fmt.Sprintf("http://127.0.0.1:%d", port), nil
		}
		time.Sleep(150 * time.Millisecond)
	}

	e.StopServer()
	return "", fmt.Errorf("whisper_local: whisper-server not ready within 45s (%s)", strings.TrimSpace(stderrBuf.String()))
}

func (e *LocalWhisperEngine) startDesktopReaperLocked() {
	// Spawn idle reaper once when desktop server is first started.
	// Uses reaperStop channel for graceful shutdown.
	if e.desktopPort == 0 {
		return
	}
	// Idempotent via a small check on desktopProc startup: lightweight ticker goroutine.
	go func(stopCh <-chan struct{}) {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-stopCh:
				return
			case <-ticker.C:
				e.mu.Lock()
				if e.desktopProc == nil {
					e.mu.Unlock()
					return
				}
				now := time.Now()
				if now.After(e.desktopBusy) && !e.desktopTouch.IsZero() && now.Sub(e.desktopTouch) >= e.idleTimeout {
					e.stopDesktopLocked()
					e.mu.Unlock()
					return
				}
				e.mu.Unlock()
			}
		}
	}(e.reaperStop)
}

func (e *LocalWhisperEngine) touchDesktopServer() {
	e.mu.Lock()
	e.desktopBusy = time.Time{}
	e.desktopTouch = time.Now()
	e.mu.Unlock()
}

func (e *LocalWhisperEngine) stopDesktopLocked() {
	if e.desktopProc != nil && e.desktopProc.Process != nil {
		_ = e.desktopProc.Process.Kill()
	}
	e.desktopProc = nil
	e.desktopPort = 0
	e.desktopKey = ""
	e.desktopBusy = time.Time{}
}

func runDesktopWhisperCLI(ctx context.Context, cliBin, wavPath, modelPath, vadPath, lang string, threads int) (string, error) {
	args := []string{
		"-m", modelPath,
		"-f", wavPath,
		"-l", lang,
		"-t", strconv.Itoa(threads),
		"-nt",
	}
	if vadPath != "" {
		args = append(args, "--vad", "--vad-model", vadPath)
	}
	cmd := exec.CommandContext(ctx, cliBin, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("whisper-cli: %w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), nil
}

func decodeToWav16kDesktop(ctx context.Context, inPath, wavPath, mimeType string) error {
	if isPCM16kMonoWav(inPath) {
		raw, err := os.ReadFile(inPath)
		if err == nil {
			return os.WriteFile(wavPath, raw, 0o600)
		}
	}
	if ffmpeg, err := exec.LookPath("ffmpeg"); err == nil && ffmpeg != "" {
		cmd := exec.CommandContext(ctx, ffmpeg,
			"-hide_banner", "-loglevel", "error", "-y",
			"-i", inPath,
			"-ar", "16000", "-ac", "1", "-c:a", "pcm_s16le",
			wavPath,
		)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("ffmpeg decode failed: %w (%s)", err, strings.TrimSpace(stderr.String()))
		}
		return nil
	}
	if runtime.GOOS == "darwin" {
		if afc, err := exec.LookPath("afconvert"); err == nil && afc != "" {
			cmd := exec.CommandContext(ctx, afc, "-f", "WAVE", "-d", "LEI16@16000", "-c", "1", inPath, wavPath)
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			if err := cmd.Run(); err == nil {
				return nil
			}
		}
	}
	// If input is already WAV (any sample rate), pass through so whisper.cpp can resample if supported.
	if strings.Contains(strings.ToLower(mimeType), "wav") || strings.HasSuffix(strings.ToLower(inPath), ".wav") {
		raw, err := os.ReadFile(inPath)
		if err == nil {
			return os.WriteFile(wavPath, raw, 0o600)
		}
	}
	return errors.New("whisper_local: ffmpeg is required on desktop to decode OGG/Opus/M4A/MP3 to 16kHz WAV")
}

func isPCM16kMonoWav(path string) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	hdr := make([]byte, 44)
	if _, err := io.ReadFull(f, hdr); err != nil {
		return false
	}
	if string(hdr[0:4]) != "RIFF" || string(hdr[8:12]) != "WAVE" {
		return false
	}
	audioFmt := uint16(hdr[20]) | uint16(hdr[21])<<8
	channels := uint16(hdr[22]) | uint16(hdr[23])<<8
	sampleRate := uint32(hdr[24]) | uint32(hdr[25])<<8 | uint32(hdr[26])<<16 | uint32(hdr[27])<<24
	bits := uint16(hdr[34]) | uint16(hdr[35])<<8
	return audioFmt == 1 && channels == 1 && sampleRate == 16000 && bits == 16
}

func (e *LocalWhisperEngine) decodeWavViaBridge(ctx context.Context, inputPath, wavPath string) error {
	payload, _ := json.Marshal(map[string]string{
		"input_path":  inputPath,
		"output_path": wavPath,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.bridgeURL+"/decode-wav", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if e.bridgeToken != "" {
		req.Header.Set("X-MirrorTap-Bridge-Token", e.bridgeToken)
	}
	resp, err := e.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("audio bridge /decode-wav HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

func (e *LocalWhisperEngine) ensureWhisperBridge(
	ctx context.Context,
	modelPath, vadPath, lang string,
	threads, idleSec int,
) (string, error) {
	payload, _ := json.Marshal(map[string]any{
		"model_path":     modelPath,
		"vad_model_path": vadPath,
		"lang":           lang,
		"threads":        threads,
		"idle_sec":       idleSec,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.bridgeURL+"/ensure-whisper", bytes.NewReader(payload))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	if e.bridgeToken != "" {
		req.Header.Set("X-MirrorTap-Bridge-Token", e.bridgeToken)
	}
	resp, err := e.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("audio bridge /ensure-whisper HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var parsed struct {
		OK         bool   `json:"ok"`
		WhisperURL string `json:"whisper_url"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return "", err
	}
	cleanURL := strings.TrimRight(strings.TrimSpace(parsed.WhisperURL), "/")
	u, err := url.Parse(cleanURL)
	if err != nil || u.Scheme != "http" || u.Hostname() != "127.0.0.1" {
		return "", fmt.Errorf("whisper_local: invalid loopback whisper_url %q", cleanURL)
	}
	return cleanURL, nil
}

func (e *LocalWhisperEngine) touchWhisperBridge() {
	if e.bridgeURL == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.bridgeURL+"/touch-whisper", strings.NewReader("{}"))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if e.bridgeToken != "" {
		req.Header.Set("X-MirrorTap-Bridge-Token", e.bridgeToken)
	}
	if resp, err := e.httpClient.Do(req); err == nil {
		_ = resp.Body.Close()
	}
}

func (e *LocalWhisperEngine) stopWhisperBridge() {
	if e.bridgeURL == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.bridgeURL+"/stop-whisper", strings.NewReader("{}"))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if e.bridgeToken != "" {
		req.Header.Set("X-MirrorTap-Bridge-Token", e.bridgeToken)
	}
	if resp, err := e.httpClient.Do(req); err == nil {
		_ = resp.Body.Close()
	}
}

func (e *LocalWhisperEngine) callWhisperInference(ctx context.Context, baseURL, wavPath, lang string, audioCtx int) (string, error) {
	f, err := os.Open(wavPath)
	if err != nil {
		return "", err
	}
	defer f.Close()

	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	part, err := mw.CreateFormFile("file", filepath.Base(wavPath))
	if err != nil {
		return "", err
	}
	if _, err := io.Copy(part, f); err != nil {
		return "", err
	}
	_ = mw.WriteField("temperature", "0.0")
	_ = mw.WriteField("temperature_inc", "0.4")
	_ = mw.WriteField("best_of", "1")
	_ = mw.WriteField("token_timestamps", "false")
	_ = mw.WriteField("audio_ctx", strconv.Itoa(audioCtx))
	_ = mw.WriteField("response_format", "verbose_json")
	if strings.TrimSpace(lang) != "" {
		_ = mw.WriteField("language", lang)
	}
	if err := mw.Close(); err != nil {
		return "", err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/inference", &body)
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())

	resp, err := e.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return "", err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("whisper-server HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return parseVerboseWhisperJSON(raw), nil
}

// computeDynamicAudioCtx shrinks Whisper's 30s encoder window for short voice notes (<18s)
// with +6s margin (min 512 frames ≈ 10.2s), giving ~3-4x faster CPU inference without clipping.
// For >=18s audio returns 0 (full 30s sliding window).
func computeDynamicAudioCtx(wavSizeBytes int64) int {
	if wavSizeBytes <= 44 {
		return 0
	}
	durSec := float64(wavSizeBytes-44) / 32000.0
	if durSec <= 0 || durSec >= 18.0 {
		return 0
	}
	rawCtx := int(math.Ceil((durSec + 6.0) * 50.0))
	ctx := ((rawCtx + 63) / 64) * 64
	if ctx < 512 {
		ctx = 512
	}
	if ctx >= 1408 {
		return 0
	}
	return ctx
}

type whisperVerboseSegment struct {
	Text         string  `json:"text"`
	NoSpeechProb float64 `json:"no_speech_prob"`
	AvgLogprob   float64 `json:"avg_logprob"`
}

type whisperVerboseResponse struct {
	Text     string                  `json:"text"`
	Segments []whisperVerboseSegment `json:"segments"`
}

func parseVerboseWhisperJSON(raw []byte) string {
	var parsed whisperVerboseResponse
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return strings.TrimSpace(string(raw))
	}
	if len(parsed.Segments) == 0 {
		return parsed.Text
	}
	var buf strings.Builder
	skippedPrev := false
	for _, seg := range parsed.Segments {
		rawText := strings.ReplaceAll(seg.Text, "\r", "")
		rawText = strings.ReplaceAll(rawText, "\n", " ")
		if strings.TrimSpace(rawText) == "" {
			continue
		}
		if seg.AvgLogprob < -1.0 {
			skippedPrev = true
			continue
		}
		if seg.NoSpeechProb >= 0.70 && seg.AvgLogprob < -0.55 {
			skippedPrev = true
			continue
		}
		if buf.Len() > 0 {
			hasLeadingSpace := len(rawText) > 0 && unicode.IsSpace(rune(rawText[0]))
			if !hasLeadingSpace {
				prevStr := buf.String()
				lastRune, _ := utf8.DecodeLastRuneInString(prevStr)
				firstRune, _ := utf8.DecodeRuneInString(rawText)
				needSpace := skippedPrev ||
					(!unicode.IsSpace(lastRune) && strings.ContainsRune(".!?,;:", lastRune) && !strings.ContainsRune(".!?,;:", firstRune))
				if needSpace {
					buf.WriteByte(' ')
				}
			}
		}
		buf.WriteString(rawText)
		skippedPrev = false
	}
	return strings.Join(strings.Fields(buf.String()), " ")
}

func cleanWhisperTranscript(raw string) string {
	clean := strings.Join(strings.Fields(strings.TrimSpace(raw)), " ")
	if clean == "" {
		return ""
	}
	low := strings.ToLower(clean)
	noiseMarkers := []string{
		"[música]", "[musica]", "(música)", "(musica)", "[silêncio]", "[silencio]",
		"[music]", "[silence]", "[blank_audio]", "(risos)", "[aplausos]",
		"legendas pela comunidade", "obrigado por assistir", "inscreva-se no canal",
		"thank you for watching", "thanks for watching",
	}
	for _, nm := range noiseMarkers {
		if low == nm {
			return ""
		}
	}
	return clean
}

func isLoopbackHTTPAlive(port int) bool {
	cli := &http.Client{Timeout: 600 * time.Millisecond}
	resp, err := cli.Get(fmt.Sprintf("http://127.0.0.1:%d/", port))
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	return resp.StatusCode >= 200 && resp.StatusCode < 500
}

func maxDuration(a, b time.Duration) time.Duration {
	if a > b {
		return a
	}
	return b
}

type limitedBuffer struct {
	buf *bytes.Buffer
	max int
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	if l.buf.Len() < l.max {
		rem := l.max - l.buf.Len()
		if len(p) > rem {
			l.buf.Write(p[:rem])
		} else {
			l.buf.Write(p)
		}
	}
	return len(p), nil
}
