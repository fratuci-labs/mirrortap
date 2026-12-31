package transcribe

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/fratuci-labs/mirrortap/internal/config"
)

// Result contains the text returned by a speech-to-text backend.
type Result struct {
	Text     string
	Language string
	Provider string
	Model    string
}

// Transcriber converts transient audio bytes into plain text.
type Transcriber interface {
	Transcribe(ctx context.Context, audio []byte, mimeType, fileName string) (Result, error)
}

// New constructs a Transcriber from TranscriptionConfig (returns nil, nil when disabled).
func New(cfg config.TranscriptionConfig) (Transcriber, error) {
	return NewWithEngine(cfg, nil)
}

// NewWithEngine constructs a Transcriber, using localEngine when provider is "whisper_local".
func NewWithEngine(cfg config.TranscriptionConfig, localEngine *LocalWhisperEngine) (Transcriber, error) {
	if !cfg.Enabled {
		return nil, nil
	}
	switch strings.ToLower(strings.TrimSpace(cfg.Provider)) {
	case config.TranscribeProviderWhisperLocal:
		if localEngine == nil {
			mgr := NewWhisperModelManager("", cfg.ModelDir, nil)
			localEngine = NewLocalWhisperEngine(mgr)
		}
		return localEngine.TranscriberFor(cfg), nil
	case "", config.TranscribeProviderOpenAI:
		if strings.TrimSpace(cfg.EndpointURL) == "" {
			cfg.EndpointURL = "https://api.openai.com/v1/audio/transcriptions"
		}
		return NewOpenAICompatible(cfg), nil
	case config.TranscribeProviderCommand:
		if len(cfg.Command) == 0 {
			return nil, errors.New("transcribe: command provider requires non-empty command args")
		}
		return NewCommand(cfg), nil
	default:
		return nil, fmt.Errorf("transcribe: unsupported provider %q", cfg.Provider)
	}
}

func inferAudioExt(mimeType, fileName string) string {
	lowerFile := strings.ToLower(strings.TrimSpace(fileName))
	for _, ext := range []string{".ogg", ".opus", ".mp3", ".m4a", ".wav", ".webm", ".flac", ".aac", ".amr"} {
		if strings.HasSuffix(lowerFile, ext) {
			return ext
		}
	}
	low := strings.ToLower(strings.TrimSpace(mimeType))
	switch {
	case strings.Contains(low, "ogg"), strings.Contains(low, "opus"):
		return ".ogg"
	case strings.Contains(low, "mpeg"), strings.Contains(low, "mp3"):
		return ".mp3"
	case strings.Contains(low, "mp4"), strings.Contains(low, "m4a"), strings.Contains(low, "aac"):
		return ".m4a"
	case strings.Contains(low, "wav"):
		return ".wav"
	case strings.Contains(low, "webm"):
		return ".webm"
	case strings.Contains(low, "flac"):
		return ".flac"
	default:
		return ".ogg"
	}
}
