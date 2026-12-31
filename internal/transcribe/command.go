package transcribe

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"

	"github.com/fratuci-labs/mirrortap/internal/config"
)

// Command executes a user-configured local CLI binary (e.g. whisper-cli) against an ephemeral 0600 file.
// The temporary audio file is immediately deleted after transcription completes.
type Command struct {
	cfg config.TranscriptionConfig
}

// NewCommand creates a local CLI command transcriber.
func NewCommand(cfg config.TranscriptionConfig) *Command {
	return &Command{cfg: cfg}
}

// Transcribe writes audio to a temporary 0600 file, executes the command replacing {{file}}, and deletes the file.
func (c *Command) Transcribe(ctx context.Context, audio []byte, mimeType, fileName string) (Result, error) {
	if len(audio) == 0 {
		return Result{}, errors.New("transcribe: empty audio payload")
	}
	if maxB := c.cfg.EffectiveMaxBytes(); maxB > 0 && int64(len(audio)) > maxB {
		return Result{}, fmt.Errorf("transcribe: audio size %d exceeds max_bytes %d", len(audio), maxB)
	}
	if len(c.cfg.Command) == 0 {
		return Result{}, errors.New("transcribe: command not configured")
	}

	ext := inferAudioExt(mimeType, fileName)
	tmpFile, err := os.CreateTemp("", "mirrortap-stt-*"+ext)
	if err != nil {
		return Result{}, err
	}
	tmpPath := tmpFile.Name()
	defer os.Remove(tmpPath)

	if err := tmpFile.Chmod(0o600); err != nil {
		_ = tmpFile.Close()
		return Result{}, err
	}
	if _, err := tmpFile.Write(audio); err != nil {
		_ = tmpFile.Close()
		return Result{}, err
	}
	if err := tmpFile.Close(); err != nil {
		return Result{}, err
	}

	args := make([]string, 0, len(c.cfg.Command)-1)
	replaced := false
	for _, arg := range c.cfg.Command[1:] {
		if strings.Contains(arg, "{{file}}") {
			arg = strings.ReplaceAll(arg, "{{file}}", tmpPath)
			replaced = true
		}
		if strings.Contains(arg, "{{language}}") {
			arg = strings.ReplaceAll(arg, "{{language}}", c.cfg.Language)
		}
		args = append(args, arg)
	}
	if !replaced {
		args = append(args, tmpPath)
	}

	cmdCtx, cancel := context.WithTimeout(ctx, c.cfg.EffectiveTimeout())
	defer cancel()

	cmd := exec.CommandContext(cmdCtx, c.cfg.Command[0], args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		errOut := strings.TrimSpace(stderr.String())
		if errOut != "" {
			return Result{}, fmt.Errorf("transcribe command failed: %w (%s)", err, errOut)
		}
		return Result{}, fmt.Errorf("transcribe command failed: %w", err)
	}

	return Result{
		Text:     strings.TrimSpace(stdout.String()),
		Language: strings.TrimSpace(c.cfg.Language),
		Provider: config.TranscribeProviderCommand,
		Model:    strings.TrimSpace(c.cfg.Model),
	}, nil
}
