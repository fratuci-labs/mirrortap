package transcribe

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

// WhisperModelEntry describes an official GGML Whisper model available for on-demand download.
type WhisperModelEntry struct {
	ID             string `json:"id"`
	Name           string `json:"name"`
	Filename       string `json:"filename"`
	SizeMB         int    `json:"size_mb"`
	Recommended    bool   `json:"recommended,omitempty"`
	Description    string `json:"description"`
	DownloadURL    string `json:"-"`
	ExpectedSHA256 string `json:"expected_sha256,omitempty"`
	Installed      bool   `json:"installed"`
	Active         bool   `json:"active"`
}

// WhisperDownloadState tracks real-time progress for an on-demand model download.
type WhisperDownloadState struct {
	InProgress   bool    `json:"in_progress"`
	ModelID      string  `json:"model_id,omitempty"`
	ProgressPct  float64 `json:"progress_pct"`
	DownloadedMB float64 `json:"downloaded_mb"`
	TotalMB      float64 `json:"total_mb"`
	Stage        string  `json:"stage,omitempty"`
	Error        string  `json:"error,omitempty"`
}

// WhisperModelsStatus consolidates local Whisper engine readiness, installed models, and download progress.
type WhisperModelsStatus struct {
	EngineReady     bool                 `json:"engine_ready"`
	EngineKind      string               `json:"engine_kind"`
	EngineNote      string               `json:"engine_note,omitempty"`
	ModelDir        string               `json:"model_dir"`
	VADReady        bool                 `json:"vad_ready"`
	ActiveModelID   string               `json:"active_model_id,omitempty"`
	ActiveModelName string               `json:"active_model_name,omitempty"`
	Models          []WhisperModelEntry  `json:"models"`
	Download        WhisperDownloadState `json:"download"`
}

const (
	DefaultWhisperModelID    = "small-q5_1"
	whisperVADFilename       = "ggml-silero-v5.1.2.bin"
	whisperVADURL            = "https://huggingface.co/ggml-org/whisper-vad/resolve/main/ggml-silero-v5.1.2.bin"
	whisperVADExpectedSHA256 = "29940d98d42b91fbd05ce489f3ecf7c72f0a42f027e4875919a28fb4c04ea2cf"
)

var defaultWhisperCatalog = []WhisperModelEntry{
	{
		ID:             DefaultWhisperModelID,
		Name:           "Small Q5_1 (Padrão • Alta Precisão)",
		Filename:       "ggml-small-q5_1.bin",
		SizeMB:         181,
		Recommended:    true,
		Description:    "Alta precisão em PT-BR e multilíngue (~181 MB + Silero VAD 0,9 MB). Baixado sob demanda automaticamente ao habilitar a transcrição.",
		DownloadURL:    "https://huggingface.co/ggerganov/whisper.cpp/resolve/5359861c739e955e79d9a303bcbc70fb988958b1/ggml-small-q5_1.bin",
		ExpectedSHA256: "ae85e4a935d7a567bd102fe55afc16bb595bdb618e11b2fc7591bc08120411bb",
	},
}

// WhisperModelManager handles discovery, selection, deletion, and SHA-256 verified on-demand downloads
// of official whisper.cpp GGML models and Silero VAD.
type WhisperModelManager struct {
	mu       sync.Mutex
	modelDir string
	catalog  []WhisperModelEntry
	vadURL   string
	vadSHA   string
	httpCli  *http.Client
	dlState  WhisperDownloadState
	onReload func()
}

// NewWhisperModelManager creates a manager storing downloaded models inside modelDir
// (falling back to <dataDir>/models or ~/.cache/mirrortap/models).
func NewWhisperModelManager(dataDir, modelDirOverride string, onReload func()) *WhisperModelManager {
	dir := strings.TrimSpace(modelDirOverride)
	if dir == "" {
		dir = strings.TrimSpace(os.Getenv("MIRRORTAP_WHISPER_MODEL_DIR"))
	}
	if dir == "" {
		if strings.TrimSpace(dataDir) != "" {
			dir = filepath.Join(dataDir, "models")
		} else if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
			dir = filepath.Join(home, ".cache", "mirrortap", "models")
		} else {
			dir = filepath.Join(os.TempDir(), "mirrortap-models")
		}
	}
	cat := make([]WhisperModelEntry, len(defaultWhisperCatalog))
	copy(cat, defaultWhisperCatalog)
	return &WhisperModelManager{
		modelDir: dir,
		catalog:  cat,
		vadURL:   whisperVADURL,
		vadSHA:   whisperVADExpectedSHA256,
		httpCli:  &http.Client{Timeout: 25 * time.Minute},
		onReload: onReload,
	}
}

// ModelDir returns the directory where downloaded GGML models are stored.
func (m *WhisperModelManager) ModelDir() string {
	if m == nil {
		return ""
	}
	return m.modelDir
}

func (m *WhisperModelManager) readActiveFilename() string {
	raw, err := os.ReadFile(filepath.Join(m.modelDir, "active_model.txt"))
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(raw))
}

func (m *WhisperModelManager) searchDirs() []string {
	dirs := []string{m.modelDir}
	if exe, err := os.Executable(); err == nil && exe != "" {
		exeDir := filepath.Dir(exe)
		dirs = append(dirs, filepath.Join(exeDir, "models"), filepath.Join(exeDir, "..", "models"))
	}
	return dirs
}

// FindInstalledModelPath returns the path to filename if installed and non-empty (>1 MB).
func (m *WhisperModelManager) FindInstalledModelPath(filename string) string {
	if m == nil || strings.TrimSpace(filename) == "" {
		return ""
	}
	for _, d := range m.searchDirs() {
		cand := filepath.Join(d, filename)
		if fi, err := os.Stat(cand); err == nil && !fi.IsDir() && fi.Size() > 1_000_000 {
			return cand
		}
	}
	return ""
}

// ResolveActiveModelPath resolves the model file to use: explicit override > preferredModelID > active_model.txt > first installed.
func (m *WhisperModelManager) ResolveActiveModelPath(preferredModelID string) (modelPath string, modelID string) {
	if explicit := strings.TrimSpace(os.Getenv("MIRRORTAP_WHISPER_MODEL")); explicit != "" {
		if fi, err := os.Stat(explicit); err == nil && !fi.IsDir() {
			return explicit, filepath.Base(explicit)
		}
	}
	if m == nil {
		return "", ""
	}
	pref := strings.TrimSpace(preferredModelID)
	if pref != "" {
		if fi, err := os.Stat(pref); err == nil && !fi.IsDir() {
			return pref, filepath.Base(pref)
		}
		if entry, ok := m.findCatalogEntry(pref); ok {
			if p := m.FindInstalledModelPath(entry.Filename); p != "" {
				return p, entry.ID
			}
		}
	}
	if activeFn := m.readActiveFilename(); activeFn != "" {
		if p := m.FindInstalledModelPath(activeFn); p != "" {
			for _, e := range m.catalog {
				if e.Filename == activeFn {
					return p, e.ID
				}
			}
			return p, activeFn
		}
	}
	for _, e := range m.orderedCatalog() {
		if p := m.FindInstalledModelPath(e.Filename); p != "" {
			return p, e.ID
		}
	}
	return "", ""
}

// ResolveVADModelPath returns the Silero VAD GGML model path if available.
func (m *WhisperModelManager) ResolveVADModelPath() string {
	if env := strings.TrimSpace(os.Getenv("MIRRORTAP_WHISPER_VAD_MODEL")); env != "" {
		if fi, err := os.Stat(env); err == nil && !fi.IsDir() {
			return env
		}
	}
	if m == nil {
		return ""
	}
	for _, d := range m.searchDirs() {
		cand := filepath.Join(d, whisperVADFilename)
		if fi, err := os.Stat(cand); err == nil && !fi.IsDir() && fi.Size() > 50_000 {
			return cand
		}
	}
	return ""
}

func (m *WhisperModelManager) orderedCatalog() []WhisperModelEntry {
	out := make([]WhisperModelEntry, len(m.catalog))
	copy(out, m.catalog)
	return out
}

// EnsureDefaultModelDownload starts an on-demand download of small-q5_1 (+ Silero VAD)
// if it is not yet installed and no download is currently running.
func (m *WhisperModelManager) EnsureDefaultModelDownload() {
	if m == nil {
		return
	}
	entry, ok := m.findCatalogEntry(DefaultWhisperModelID)
	if !ok {
		return
	}
	if m.FindInstalledModelPath(entry.Filename) != "" && m.ResolveVADModelPath() != "" {
		return
	}
	_ = m.StartDownload(entry.ID)
}

func (m *WhisperModelManager) findCatalogEntry(modelID string) (WhisperModelEntry, bool) {
	id := strings.ToLower(strings.TrimSpace(modelID))
	for _, e := range m.catalog {
		if strings.ToLower(e.ID) == id || strings.ToLower(e.Filename) == id {
			return e, true
		}
	}
	return WhisperModelEntry{}, false
}

// DetectLocalEngine reports whether a native Whisper runtime is available on this device.
func DetectLocalEngine() (ready bool, kind string, note string) {
	if bridgeURL := strings.TrimSpace(os.Getenv("MIRRORTAP_WHISPER_BRIDGE_URL")); bridgeURL != "" {
		if strings.TrimSpace(os.Getenv("MIRRORTAP_WHISPER_BINARY_AVAILABLE")) == "0" {
			return false, "android_bridge", "Bridge Android ativo, mas libwhisper_server.so não foi embutido neste APK."
		}
		return true, "android_bridge", "Motor nativo Android (libwhisper_server.so) com hibernação automática de RAM (5 min)."
	}
	if p := findDesktopWhisperServer(); p != "" {
		return true, "whisper-server", fmt.Sprintf("Motor local pronto (%s) com hibernação automática de RAM.", filepath.Base(p))
	}
	if p := findDesktopWhisperCLI(); p != "" {
		return true, "whisper-cli", fmt.Sprintf("Motor CLI local pronto (%s).", filepath.Base(p))
	}
	if runtime.GOOS == "darwin" {
		return false, "missing", "Instale whisper-cpp via Homebrew (brew install whisper-cpp ffmpeg) ou use provedor HTTP OpenAI-compatível."
	}
	return false, "missing", "Binário whisper-server ou whisper-cli não encontrado no PATH. Instale whisper.cpp + ffmpeg ou defina MIRRORTAP_WHISPER_SERVER_BIN."
}

// Status returns the complete model catalog, active model, engine readiness, and download progress.
func (m *WhisperModelManager) Status() WhisperModelsStatus {
	m.mu.Lock()
	dl := m.dlState
	m.mu.Unlock()

	explicitFile := m.readActiveFilename()
	ordered := m.orderedCatalog()
	entries := make([]WhisperModelEntry, 0, len(ordered))
	activeID := ""
	activeName := ""

	for _, base := range ordered {
		item := base
		item.Installed = m.FindInstalledModelPath(item.Filename) != ""
		if item.Installed && explicitFile != "" && item.Filename == explicitFile {
			item.Active = true
			activeID = item.ID
			activeName = item.Name
		}
		entries = append(entries, item)
	}
	if activeID == "" {
		for i := range entries {
			if entries[i].Installed {
				entries[i].Active = true
				activeID = entries[i].ID
				activeName = entries[i].Name
				break
			}
		}
	}

	ready, kind, note := DetectLocalEngine()
	return WhisperModelsStatus{
		EngineReady:     ready,
		EngineKind:      kind,
		EngineNote:      note,
		ModelDir:        m.modelDir,
		VADReady:        m.ResolveVADModelPath() != "",
		ActiveModelID:   activeID,
		ActiveModelName: activeName,
		Models:          entries,
		Download:        dl,
	}
}

// SelectModel switches the active local Whisper model (must already be downloaded).
func (m *WhisperModelManager) SelectModel(modelID string) error {
	entry, ok := m.findCatalogEntry(modelID)
	if !ok {
		return fmt.Errorf("whisper: unknown model %q", modelID)
	}
	if m.FindInstalledModelPath(entry.Filename) == "" {
		return fmt.Errorf("whisper: model %q is not downloaded yet", entry.ID)
	}
	if err := os.MkdirAll(m.modelDir, 0o750); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(m.modelDir, "active_model.txt"), []byte(entry.Filename+"\n"), 0o600); err != nil {
		return err
	}
	if m.onReload != nil {
		m.onReload()
	}
	return nil
}

// DeleteModel removes a downloaded model from modelDir to free storage.
func (m *WhisperModelManager) DeleteModel(modelID string) error {
	entry, ok := m.findCatalogEntry(modelID)
	if !ok {
		return fmt.Errorf("whisper: unknown model %q", modelID)
	}
	m.mu.Lock()
	if m.dlState.InProgress && m.dlState.ModelID == entry.ID {
		m.mu.Unlock()
		return fmt.Errorf("whisper: cannot delete %q while downloading", entry.ID)
	}
	m.mu.Unlock()

	target := filepath.Join(m.modelDir, entry.Filename)
	if err := os.Remove(target); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if m.readActiveFilename() == entry.Filename {
		_ = os.Remove(filepath.Join(m.modelDir, "active_model.txt"))
	}
	if m.onReload != nil {
		m.onReload()
	}
	return nil
}

// StartDownload starts an asynchronous SHA-256-verified on-demand download for modelID (+ Silero VAD if missing).
func (m *WhisperModelManager) StartDownload(modelID string) error {
	if strings.TrimSpace(modelID) == "" {
		modelID = DefaultWhisperModelID
	}
	entry, ok := m.findCatalogEntry(modelID)
	if !ok {
		return fmt.Errorf("whisper: unknown model %q", modelID)
	}
	m.mu.Lock()
	if m.dlState.InProgress {
		cur := m.dlState.ModelID
		m.mu.Unlock()
		return fmt.Errorf("whisper: download already in progress (%s)", cur)
	}
	m.dlState = WhisperDownloadState{
		InProgress: true,
		ModelID:    entry.ID,
		TotalMB:    float64(entry.SizeMB),
		Stage:      "Conectando ao repositório oficial de modelos...",
	}
	m.mu.Unlock()

	go m.runDownload(entry)
	return nil
}

func (m *WhisperModelManager) runDownload(entry WhisperModelEntry) {
	finishErr := func(err error) {
		m.mu.Lock()
		m.dlState.InProgress = false
		m.dlState.Error = err.Error()
		m.dlState.Stage = "Falha no download"
		m.mu.Unlock()
	}

	if err := os.MkdirAll(m.modelDir, 0o750); err != nil {
		finishErr(err)
		return
	}

	if m.ResolveVADModelPath() == "" && strings.TrimSpace(m.vadURL) != "" {
		m.mu.Lock()
		m.dlState.Stage = "Baixando filtro anti-ruído Silero VAD (0,9 MB)..."
		m.mu.Unlock()
		if vErr := m.downloadFileAtomic(context.Background(), m.vadURL, filepath.Join(m.modelDir, whisperVADFilename), m.vadSHA, false); vErr != nil {
			finishErr(fmt.Errorf("Silero VAD: %w", vErr))
			return
		}
	}

	m.mu.Lock()
	m.dlState.Stage = fmt.Sprintf("Baixando %s (%d MB)...", entry.Name, entry.SizeMB)
	m.mu.Unlock()

	destPath := filepath.Join(m.modelDir, entry.Filename)
	if err := m.downloadFileAtomic(context.Background(), entry.DownloadURL, destPath, entry.ExpectedSHA256, true); err != nil {
		finishErr(err)
		return
	}

	_ = os.WriteFile(filepath.Join(m.modelDir, "active_model.txt"), []byte(entry.Filename+"\n"), 0o600)
	if m.onReload != nil {
		m.onReload()
	}

	m.mu.Lock()
	m.dlState = WhisperDownloadState{
		InProgress:   false,
		ModelID:      entry.ID,
		ProgressPct:  100,
		DownloadedMB: float64(entry.SizeMB),
		TotalMB:      float64(entry.SizeMB),
		Stage:        "Modelo pronto!",
	}
	m.mu.Unlock()
}

func (m *WhisperModelManager) downloadFileAtomic(ctx context.Context, rawURL, destPath, expectedSHA256 string, reportProgress bool) error {
	cli := m.httpCli
	if cli == nil {
		cli = &http.Client{Timeout: 25 * time.Minute}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return err
	}
	resp, err := cli.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("download HTTP %d", resp.StatusCode)
	}

	tmpPath := destPath + ".downloading"
	out, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}

	hasher := sha256.New()
	writer := io.MultiWriter(out, hasher)
	totalBytes := resp.ContentLength
	var written int64
	buf := make([]byte, 64*1024)
	lastTick := time.Now()
	for {
		n, rErr := resp.Body.Read(buf)
		if n > 0 {
			if _, wErr := writer.Write(buf[:n]); wErr != nil {
				_ = out.Close()
				_ = os.Remove(tmpPath)
				return wErr
			}
			written += int64(n)
			if reportProgress && time.Since(lastTick) >= 150*time.Millisecond {
				lastTick = time.Now()
				m.mu.Lock()
				m.dlState.DownloadedMB = float64(written) / (1024 * 1024)
				if totalBytes > 0 {
					m.dlState.TotalMB = float64(totalBytes) / (1024 * 1024)
					m.dlState.ProgressPct = float64(written) * 100 / float64(totalBytes)
				}
				m.mu.Unlock()
			}
		}
		if rErr != nil {
			if errors.Is(rErr, io.EOF) {
				break
			}
			_ = out.Close()
			_ = os.Remove(tmpPath)
			return rErr
		}
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if exp := strings.ToLower(strings.TrimSpace(expectedSHA256)); exp != "" {
		got := hex.EncodeToString(hasher.Sum(nil))
		if got != exp {
			_ = os.Remove(tmpPath)
			return fmt.Errorf("SHA-256 mismatch for %s (expected %s, got %s)", filepath.Base(destPath), exp, got)
		}
	}
	return os.Rename(tmpPath, destPath)
}

func findDesktopWhisperServer() string {
	if explicit := strings.TrimSpace(os.Getenv("MIRRORTAP_WHISPER_SERVER_BIN")); explicit != "" {
		if fi, err := os.Stat(explicit); err == nil && !fi.IsDir() {
			return explicit
		}
	}
	for _, name := range []string{"whisper-server", "whisper-server.exe"} {
		if p, err := exec.LookPath(name); err == nil && p != "" {
			return p
		}
	}
	return ""
}

func findDesktopWhisperCLI() string {
	if explicit := strings.TrimSpace(os.Getenv("MIRRORTAP_WHISPER_CLI_BIN")); explicit != "" {
		if fi, err := os.Stat(explicit); err == nil && !fi.IsDir() {
			return explicit
		}
	}
	for _, name := range []string{"whisper-cli", "whisper-cli.exe", "main"} {
		if p, err := exec.LookPath(name); err == nil && p != "" {
			if name == "main" && !strings.Contains(strings.ToLower(p), "whisper") {
				continue
			}
			return p
		}
	}
	return ""
}
