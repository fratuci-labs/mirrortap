package sources

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/event"
	"github.com/fratuci-labs/mirrortap/internal/media"
	"github.com/fratuci-labs/mirrortap/internal/outbox"
	"github.com/fratuci-labs/mirrortap/internal/redact"
	"github.com/fratuci-labs/mirrortap/internal/storage"
	"github.com/fratuci-labs/mirrortap/internal/transcribe"
)

type channelEntry struct {
	cfg      config.ChannelConfig
	src      Source
	captured atomic.Int64
	dropped  atomic.Int64
}

// Manager coordinates all read-only channel connectors and runs the unified event pipeline:
// filters -> optional transcription (async two-phase or sync) -> zero-media / audio relay ->
// optional regex credential redaction -> outbox / passthrough webhook delivery.
type Manager struct {
	mu         sync.RWMutex
	cfg        config.Config
	store      *storage.Store
	relay      *media.Relay
	dispatcher *outbox.Dispatcher
	logger     *slog.Logger

	channels map[string]*channelEntry
	baseCtx  context.Context
	started  bool

	whisperModels *transcribe.WhisperModelManager
	whisperEngine *transcribe.LocalWhisperEngine

	transcribeSem chan struct{}
	transcribeWg  sync.WaitGroup
}

// NewManager creates a Manager and loads persisted channels/settings from SQLite (if available).
func NewManager(
	cfg config.Config,
	store *storage.Store,
	relay *media.Relay,
	dispatcher *outbox.Dispatcher,
	logger *slog.Logger,
) (*Manager, error) {
	if logger == nil {
		logger = slog.Default()
	}
	m := &Manager{
		cfg:           cfg,
		store:         store,
		relay:         relay,
		dispatcher:    dispatcher,
		logger:        logger,
		channels:      make(map[string]*channelEntry),
		transcribeSem: make(chan struct{}, 4),
	}

	m.whisperModels = transcribe.NewWhisperModelManager(cfg.DataDir, cfg.Transcription.ModelDir, func() {
		if m.whisperEngine != nil {
			m.whisperEngine.StopServer()
		}
	})
	m.whisperEngine = transcribe.NewLocalWhisperEngine(m.whisperModels)

	// Merge persisted runtime settings if present in SQLite.
	if store != nil {
		var savedWH config.WebhookConfig
		if ok, err := store.GetSetting("webhook", &savedWH); err == nil && ok {
			if strings.TrimSpace(savedWH.URL) != "" {
				m.cfg.Webhook.URL = savedWH.URL
			}
			if strings.TrimSpace(savedWH.Secret) != "" {
				m.cfg.Webhook.Secret = savedWH.Secret
			}
			if savedWH.SendBearerAuth != nil {
				m.cfg.Webhook.SendBearerAuth = savedWH.SendBearerAuth
			}
			if savedWH.TimeoutSec > 0 {
				m.cfg.Webhook.TimeoutSec = savedWH.TimeoutSec
			}
		}
		var savedZM config.ZeroMediaConfig
		if ok, err := store.GetSetting("zero_media", &savedZM); err == nil && ok {
			m.cfg.ZeroMedia = savedZM
		}
		var savedTR config.TranscriptionConfig
		if ok, err := store.GetSetting("transcription", &savedTR); err == nil && ok {
			m.cfg.Transcription = savedTR
		}
		var savedRed config.RedactionConfig
		if ok, err := store.GetSetting("redaction", &savedRed); err == nil && ok {
			m.cfg.Redaction = savedRed
		}
		var savedDel config.DeliveryConfig
		if ok, err := store.GetSetting("delivery", &savedDel); err == nil && ok {
			m.cfg.Delivery = savedDel
			if m.dispatcher != nil {
				m.dispatcher.UpdateConfig(savedDel)
			}
		}
		var savedMed config.MediaConfig
		if ok, err := store.GetSetting("media", &savedMed); err == nil && ok {
			if savedMed.SendVoiceBase64 != nil {
				m.cfg.Media.SendVoiceBase64 = savedMed.SendVoiceBase64
			}
			if savedMed.VoiceOnly != nil {
				m.cfg.Media.VoiceOnly = savedMed.VoiceOnly
			}
			if savedMed.MaxBytes > 0 {
				m.cfg.Media.MaxBytes = savedMed.MaxBytes
			}
			if savedMed.TTLSec > 0 {
				m.cfg.Media.TTLSec = savedMed.TTLSec
			}
			if strings.TrimSpace(savedMed.BaseURL) != "" {
				m.cfg.Media.BaseURL = savedMed.BaseURL
			}
			if strings.TrimSpace(savedMed.Token) != "" {
				m.cfg.Media.Token = savedMed.Token
			}
		}
	}

	// Merge config-file channels with persisted SQLite channels (SQLite wins on matching ID).
	byID := make(map[string]config.ChannelConfig, len(cfg.Channels))
	for _, ch := range cfg.Channels {
		byID[ch.ID] = ch
	}
	if store != nil {
		if persisted, err := store.ListChannels(); err == nil {
			for _, ch := range persisted {
				byID[ch.ID] = ch
			}
		}
	}

	for _, ch := range byID {
		if err := m.registerChannelLocked(ch); err != nil {
			m.logger.Warn("skipping channel during init", "channel_id", ch.ID, "driver", ch.Driver, "err", err)
		}
	}
	return m, nil
}

func (m *Manager) buildDeps() BuildDeps {
	return BuildDeps{
		DataDir: m.cfg.DataDir,
		Store:   m.store,
		NeedAudio: func(channelID string) bool {
			return m.needsAudioBytes(channelID)
		},
		VoiceOnly: func(channelID string) bool {
			return m.isVoiceOnly(channelID)
		},
		AudioMaxBytes: func(channelID string) int64 {
			return m.audioMaxBytes(channelID)
		},
	}
}

func (m *Manager) isVoiceOnly(_ string) bool {
	m.mu.RLock()
	vo := m.cfg.Media.ShouldVoiceOnly()
	m.mu.RUnlock()
	return vo
}

func (m *Manager) needsAudioBytes(channelID string) bool {
	m.mu.RLock()
	cfg := m.cfg
	ent := m.channels[channelID]
	var ch config.ChannelConfig
	if ent != nil {
		ch = ent.cfg
	}
	m.mu.RUnlock()

	zmEnabled, _, _ := cfg.EffectiveZeroMedia(ch)
	tr := cfg.EffectiveTranscription(ch)
	if tr.Enabled {
		// Even in zero-media mode, transcription may use transient RAM bytes unless zero_media explicitly forbids audio download without transcription.
		return true
	}
	if zmEnabled {
		return false
	}
	return cfg.Media.ShouldSendVoiceBase64() || (cfg.Media.EnableAudioRelay && m.relay != nil)
}

func (m *Manager) audioMaxBytes(_ string) int64 {
	m.mu.RLock()
	maxB := m.cfg.Media.EffectiveMaxBytes()
	m.mu.RUnlock()
	return maxB
}

func (m *Manager) registerChannelLocked(ch config.ChannelConfig) error {
	if err := config.ValidateChannel(&ch); err != nil {
		return err
	}
	src, err := BuildSource(ch, m.buildDeps())
	if err != nil {
		return err
	}
	m.channels[ch.ID] = &channelEntry{
		cfg: ch,
		src: src,
	}
	return nil
}

// Start starts all configured sources.
func (m *Manager) Start(ctx context.Context) error {
	m.mu.Lock()
	m.baseCtx = ctx
	m.started = true
	entries := make([]*channelEntry, 0, len(m.channels))
	for _, e := range m.channels {
		entries = append(entries, e)
	}
	m.mu.Unlock()

	for _, e := range entries {
		if err := e.src.Start(ctx, m.HandleIncoming); err != nil {
			m.logger.Error("source start failed", "channel_id", e.cfg.ID, "driver", e.cfg.Driver, "err", err)
		}
	}
	m.maybeAutoDownloadWhisper()
	return nil
}

func (m *Manager) maybeAutoDownloadWhisper() {
	if m.whisperModels == nil {
		return
	}
	m.mu.RLock()
	tr := m.cfg.Transcription
	m.mu.RUnlock()
	if tr.Enabled && strings.EqualFold(strings.TrimSpace(tr.Provider), config.TranscribeProviderWhisperLocal) {
		m.whisperModels.EnsureDefaultModelDownload()
	}
}

// Stop stops all running sources and waits for in-flight async transcriptions to finish cleanly.
func (m *Manager) Stop(ctx context.Context) error {
	m.mu.Lock()
	m.started = false
	entries := make([]*channelEntry, 0, len(m.channels))
	for _, e := range m.channels {
		entries = append(entries, e)
	}
	m.mu.Unlock()

	for _, e := range entries {
		_ = e.src.Stop(ctx)
	}
	m.transcribeWg.Wait()
	if m.whisperEngine != nil {
		_ = m.whisperEngine.Close()
	}
	return nil
}

// WhisperModels returns the on-demand local Whisper model manager.
func (m *Manager) WhisperModels() *transcribe.WhisperModelManager {
	if m == nil {
		return nil
	}
	return m.whisperModels
}

// ResolveWebhook returns the effective WebhookConfig for channelID (used by outbox.Dispatcher).
func (m *Manager) ResolveWebhook(channelID string) config.WebhookConfig {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if ent, ok := m.channels[channelID]; ok {
		return m.cfg.EffectiveWebhook(ent.cfg)
	}
	return m.cfg.Webhook
}

// ConfigSnapshot returns a safe copy of the current global config with channel list populated.
func (m *Manager) ConfigSnapshot() config.Config {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := m.cfg
	out.Channels = make([]config.ChannelConfig, 0, len(m.channels))
	for _, ent := range m.channels {
		out.Channels = append(out.Channels, ent.cfg)
	}
	sort.Slice(out.Channels, func(i, j int) bool { return out.Channels[i].ID < out.Channels[j].ID })
	return out
}

// UpdateGlobalSettings updates and persists global webhook/zero-media/transcription/redaction/delivery/media settings.
func (m *Manager) UpdateGlobalSettings(
	wh *config.WebhookConfig,
	zm *config.ZeroMediaConfig,
	tr *config.TranscriptionConfig,
	red *config.RedactionConfig,
	del *config.DeliveryConfig,
	med ...*config.MediaConfig,
) error {
	var medCfg *config.MediaConfig
	if len(med) > 0 {
		medCfg = med[0]
	}
	if red != nil {
		if _, err := redact.New(*red); err != nil {
			return err
		}
	}
	if tr != nil && tr.Enabled {
		if _, err := transcribe.NewWithEngine(*tr, m.whisperEngine); err != nil {
			return err
		}
	}

	m.mu.Lock()
	if wh != nil {
		if strings.Contains(wh.Secret, "••••") {
			wh.Secret = m.cfg.Webhook.Secret
		}
		m.cfg.Webhook = *wh
	}
	if zm != nil {
		m.cfg.ZeroMedia = *zm
	}
	if tr != nil {
		if strings.Contains(tr.APIKey, "••••") {
			tr.APIKey = m.cfg.Transcription.APIKey
		}
		m.cfg.Transcription = *tr
	}
	if red != nil {
		m.cfg.Redaction = *red
	}
	if del != nil {
		m.cfg.Delivery = *del
	}
	if medCfg != nil {
		if medCfg.SendVoiceBase64 != nil {
			m.cfg.Media.SendVoiceBase64 = medCfg.SendVoiceBase64
		}
		if medCfg.VoiceOnly != nil {
			m.cfg.Media.VoiceOnly = medCfg.VoiceOnly
		}
		if medCfg.MaxBytes > 0 {
			m.cfg.Media.MaxBytes = medCfg.MaxBytes
		}
		if medCfg.TTLSec > 0 {
			m.cfg.Media.TTLSec = medCfg.TTLSec
		}
		if strings.TrimSpace(medCfg.BaseURL) != "" {
			m.cfg.Media.BaseURL = strings.TrimSpace(medCfg.BaseURL)
		}
		if strings.TrimSpace(medCfg.Token) != "" && !strings.Contains(medCfg.Token, "••••") {
			m.cfg.Media.Token = strings.TrimSpace(medCfg.Token)
		}
	}
	curCfg := m.cfg
	m.mu.Unlock()

	if del != nil && m.dispatcher != nil {
		m.dispatcher.UpdateConfig(*del)
	}
	if m.store != nil {
		if wh != nil {
			_ = m.store.SetSetting("webhook", curCfg.Webhook)
		}
		if zm != nil {
			_ = m.store.SetSetting("zero_media", curCfg.ZeroMedia)
		}
		if tr != nil {
			_ = m.store.SetSetting("transcription", curCfg.Transcription)
		}
		if red != nil {
			_ = m.store.SetSetting("redaction", curCfg.Redaction)
		}
		if del != nil {
			_ = m.store.SetSetting("delivery", curCfg.Delivery)
		}
		if medCfg != nil {
			_ = m.store.SetSetting("media", curCfg.Media)
		}
	}
	if tr != nil {
		m.maybeAutoDownloadWhisper()
	}
	return nil
}

// UpsertChannel adds or updates a channel at runtime, preserving masked secrets if unchanged.
func (m *Manager) UpsertChannel(ch config.ChannelConfig) (config.ChannelConfig, error) {
	m.mu.Lock()
	existing := m.channels[ch.ID]
	if existing != nil {
		preserveMaskedSecrets(&ch, existing.cfg)
	}
	if err := config.ValidateChannel(&ch); err != nil {
		m.mu.Unlock()
		return config.ChannelConfig{}, err
	}
	if existing != nil && existing.cfg.Driver == ch.Driver {
		existing.cfg = ch
		src := existing.src
		m.mu.Unlock()
		if err := src.UpdateConfig(ch); err != nil {
			return config.ChannelConfig{}, err
		}
		if m.store != nil {
			_ = m.store.UpsertChannel(ch)
		}
		return ch, nil
	}

	// New channel or driver changed: replace source.
	var oldSrc Source
	if existing != nil {
		oldSrc = existing.src
	}
	src, err := BuildSource(ch, m.buildDeps())
	if err != nil {
		m.mu.Unlock()
		return config.ChannelConfig{}, err
	}
	m.channels[ch.ID] = &channelEntry{cfg: ch, src: src}
	started := m.started
	baseCtx := m.baseCtx
	m.mu.Unlock()

	if oldSrc != nil {
		_ = oldSrc.Stop(context.Background())
	}
	if m.store != nil {
		_ = m.store.UpsertChannel(ch)
	}
	if started && baseCtx != nil {
		if err := src.Start(baseCtx, m.HandleIncoming); err != nil {
			return ch, err
		}
	}
	return ch, nil
}

func preserveMaskedSecrets(dst *config.ChannelConfig, prev config.ChannelConfig) {
	if strings.Contains(dst.Credentials.BotToken, "••••") {
		dst.Credentials.BotToken = prev.Credentials.BotToken
	}
	if strings.Contains(dst.Credentials.AppToken, "••••") {
		dst.Credentials.AppToken = prev.Credentials.AppToken
	}
	if strings.Contains(dst.Credentials.TelegramAppHash, "••••") {
		dst.Credentials.TelegramAppHash = prev.Credentials.TelegramAppHash
	}
	if strings.Contains(dst.Credentials.IMAPPassword, "••••") {
		dst.Credentials.IMAPPassword = prev.Credentials.IMAPPassword
	}
	if strings.Contains(dst.Credentials.IMAPOAuthToken, "••••") {
		dst.Credentials.IMAPOAuthToken = prev.Credentials.IMAPOAuthToken
	}
	if dst.Webhook != nil && prev.Webhook != nil && strings.Contains(dst.Webhook.Secret, "••••") {
		dst.Webhook.Secret = prev.Webhook.Secret
	}
	if dst.Transcription != nil && prev.Transcription != nil && strings.Contains(dst.Transcription.APIKey, "••••") {
		dst.Transcription.APIKey = prev.Transcription.APIKey
	}
}

// DeleteChannel stops and removes a channel and its cursors.
func (m *Manager) DeleteChannel(ctx context.Context, channelID string) error {
	m.mu.Lock()
	ent := m.channels[channelID]
	delete(m.channels, channelID)
	m.mu.Unlock()

	if ent != nil {
		_ = ent.src.Stop(ctx)
	}
	if m.store != nil {
		_ = m.store.DeleteChannel(channelID)
		_ = m.store.DeleteChannelCursors(channelID)
	}
	return nil
}

// SetChannelEnabled pauses or resumes a channel without deleting its credentials/session.
func (m *Manager) SetChannelEnabled(channelID string, enabled bool) (config.ChannelConfig, error) {
	m.mu.RLock()
	ent := m.channels[channelID]
	m.mu.RUnlock()
	if ent == nil {
		return config.ChannelConfig{}, fmt.Errorf("sources: channel %q not found", channelID)
	}
	ch := ent.cfg
	ch.Enabled = enabled
	return m.UpsertChannel(ch)
}

// PairChannel triggers interactive pairing on a PairableSource (WhatsApp QR/PairPhone or Telegram QR/Phone/2FA).
func (m *Manager) PairChannel(ctx context.Context, channelID string, req PairingRequest) (SourceStatus, error) {
	m.mu.RLock()
	ent := m.channels[channelID]
	m.mu.RUnlock()
	if ent == nil {
		return SourceStatus{}, fmt.Errorf("sources: channel %q not found", channelID)
	}
	ps, ok := ent.src.(PairableSource)
	if !ok {
		return SourceStatus{}, fmt.Errorf("sources: channel %q (%s) does not support interactive pairing", channelID, ent.cfg.Driver)
	}
	return ps.Pair(ctx, req)
}

// RevokeChannel disconnects and wipes the local session for a PairableSource.
func (m *Manager) RevokeChannel(ctx context.Context, channelID string) error {
	m.mu.RLock()
	ent := m.channels[channelID]
	m.mu.RUnlock()
	if ent == nil {
		return fmt.Errorf("sources: channel %q not found", channelID)
	}
	ps, ok := ent.src.(PairableSource)
	if !ok {
		return fmt.Errorf("sources: channel %q (%s) does not support session revocation", channelID, ent.cfg.Driver)
	}
	return ps.Revoke(ctx)
}

// TestChannel runs read-only connection diagnostics for channels implementing TestableSource.
func (m *Manager) TestChannel(ctx context.Context, channelID string) (string, error) {
	m.mu.RLock()
	ent := m.channels[channelID]
	m.mu.RUnlock()
	if ent == nil {
		return "", fmt.Errorf("sources: channel %q not found", channelID)
	}
	ts, ok := ent.src.(TestableSource)
	if !ok {
		return fmt.Sprintf("channel %s (%s): status=%s", ent.cfg.ID, ent.cfg.Driver, ent.src.Status().Status), nil
	}
	return ts.TestConnection(ctx)
}

// DiscoverChannelGroups lists joined groups/channels read-only so users can pick selected groups.
func (m *Manager) DiscoverChannelGroups(ctx context.Context, channelID string) ([]event.GroupRef, error) {
	m.mu.RLock()
	ent := m.channels[channelID]
	m.mu.RUnlock()
	if ent == nil {
		return nil, fmt.Errorf("sources: channel %q not found", channelID)
	}
	gd, ok := ent.src.(GroupDiscoverableSource)
	if !ok {
		return []event.GroupRef{}, nil
	}
	return gd.DiscoverGroups(ctx)
}

// UpdateChannelFilters updates a channel's routing filters without requiring credentials to be re-submitted.
func (m *Manager) UpdateChannelFilters(channelID string, filters event.FilterConfig) (config.ChannelConfig, error) {
	m.mu.RLock()
	ent := m.channels[channelID]
	m.mu.RUnlock()
	if ent == nil {
		return config.ChannelConfig{}, fmt.Errorf("sources: channel %q not found", channelID)
	}
	ch := ent.cfg
	ch.Filters = filters
	return m.UpsertChannel(ch)
}

// GetChannelStatus returns live status for a single channel.
func (m *Manager) GetChannelStatus(channelID string) (SourceStatus, bool) {
	m.mu.RLock()
	ent := m.channels[channelID]
	m.mu.RUnlock()
	if ent == nil {
		return SourceStatus{}, false
	}
	st := ent.src.Status()
	st.ChannelID = ent.cfg.ID
	st.Label = ent.cfg.Label
	st.Driver = ent.cfg.Driver
	st.ChannelType = ent.cfg.ChannelType()
	st.Enabled = ent.cfg.Enabled
	st.EventsCaptured = ent.captured.Load()
	st.EventsDropped = ent.dropped.Load()
	return st, true
}

// ListStatuses returns live status snapshots for all configured channels sorted by channel_id.
func (m *Manager) ListStatuses() []SourceStatus {
	m.mu.RLock()
	entries := make([]*channelEntry, 0, len(m.channels))
	for _, e := range m.channels {
		entries = append(entries, e)
	}
	m.mu.RUnlock()

	out := make([]SourceStatus, 0, len(entries))
	for _, ent := range entries {
		st := ent.src.Status()
		st.ChannelID = ent.cfg.ID
		st.Label = ent.cfg.Label
		st.Driver = ent.cfg.Driver
		st.ChannelType = ent.cfg.ChannelType()
		st.Enabled = ent.cfg.Enabled
		st.EventsCaptured = ent.captured.Load()
		st.EventsDropped = ent.dropped.Load()
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ChannelID < out[j].ChannelID })
	return out
}

// RecordDrop increments a channel's dropped event counter.
func (m *Manager) RecordDrop(channelID string) {
	m.mu.RLock()
	ent := m.channels[channelID]
	m.mu.RUnlock()
	if ent != nil {
		ent.dropped.Add(1)
	}
}

// HandleIncoming executes the unified pipeline for every passively captured event:
// 1. Optional audio relay (when not in zero-media mode and relay enabled)
// 2. Optional speech-to-text transcription (async two-phase or sync)
// 3. Optional zero-media output stripping
// 4. Optional pure-regex password & credential redaction
// 5. Webhook dispatch via outbox or stateless passthrough
func (m *Manager) HandleIncoming(ctx context.Context, inc event.IncomingEvent) error {
	m.mu.RLock()
	cfg := m.cfg
	ent := m.channels[inc.Event.ChannelID]
	var ch config.ChannelConfig
	if ent != nil {
		ch = ent.cfg
	}
	m.mu.RUnlock()

	evt := inc.Event.Clone()
	if strings.TrimSpace(evt.OccurredAt) == "" {
		evt.OccurredAt = event.FormatTimestamp(time.Now().UTC())
	}

	zmEnabled, stripAttachments, placeholder := cfg.EffectiveZeroMedia(ch)
	trCfg := cfg.EffectiveTranscription(ch)
	redCfg := cfg.EffectiveRedaction(ch)

	redactor, err := redact.New(redCfg)
	if err != nil {
		m.logger.Warn("redactor init failed, skipping redaction", "channel_id", evt.ChannelID, "err", err)
	}

	hasAudioBytes := inc.Audio != nil && len(inc.Audio.Data) > 0
	voiceAllowed := hasAudioBytes &&
		(!cfg.Media.ShouldVoiceOnly() || inc.Audio.IsVoice) &&
		int64(len(inc.Audio.Data)) <= cfg.Media.EffectiveMaxBytes()

	// 1a. In-RAM voice-note Base64 delivery (zero disk files, native PTT/voice notes <= 5 MiB).
	if voiceAllowed && !zmEnabled && cfg.Media.ShouldSendVoiceBase64() {
		evt.IsVoice = inc.Audio.IsVoice
		evt.AudioMime = inc.Audio.MimeType
		evt.AudioBase64 = base64.StdEncoding.EncodeToString(inc.Audio.Data)
	}

	// 1b. Optional local ephemeral audio relay (only when zero_media is OFF and relay is explicitly ON).
	if voiceAllowed && !zmEnabled && cfg.Media.EnableAudioRelay && m.relay != nil {
		if _, urlStr, sErr := m.relay.Store(inc.Audio.Data, inc.Audio.MimeType, inc.Audio.FileName); sErr == nil {
			evt.AudioURL = urlStr
			if evt.AudioMime == "" {
				evt.AudioMime = inc.Audio.MimeType
			}
		} else {
			m.logger.Warn("ephemeral audio relay store skipped", "channel_id", evt.ChannelID, "err", sErr)
		}
	}

	// 2. Optional audio transcription (async two-phase default, or sync inline).
	var launchAsyncAudio *event.AudioPayload
	if voiceAllowed && trCfg.Enabled && evt.EventType == event.EventMessageCreated {
		trBackend, tErr := transcribe.NewWithEngine(trCfg, m.whisperEngine)
		if tErr != nil {
			m.logger.Warn("transcriber init failed", "channel_id", evt.ChannelID, "err", tErr)
		} else if trBackend != nil {
			if trCfg.EffectiveDispatchMode() == config.TranscribeDispatchSync {
				res, trErr := trBackend.Transcribe(ctx, inc.Audio.Data, inc.Audio.MimeType, inc.Audio.FileName)
				if trErr == nil && strings.TrimSpace(res.Text) != "" {
					evt.Transcript = res.Text
					evt.TranscribedAt = event.FormatTimestamp(time.Now().UTC())
					evt.Transcription = &event.TranscriptionInfo{
						Status:          event.TranscriptionCompleted,
						Language:        res.Language,
						MimeType:        inc.Audio.MimeType,
						DurationSeconds: inc.Audio.DurationSeconds,
						Provider:        res.Provider,
						Model:           res.Model,
					}
					applyTranscriptToBody(&evt, res.Text, trCfg.EffectiveMode())
				} else if trErr != nil {
					evt.Transcription = &event.TranscriptionInfo{
						Status:          event.TranscriptionFailed,
						MimeType:        inc.Audio.MimeType,
						DurationSeconds: inc.Audio.DurationSeconds,
						Provider:        trCfg.Provider,
						Model:           trCfg.Model,
						Error:           trErr.Error(),
					}
				}
			} else {
				// Async two-phase mode: emit message.created immediately with status="pending",
				// then transcribe in background and emit correlated message.transcribed event.
				evt.Transcription = &event.TranscriptionInfo{
					Status:          event.TranscriptionPending,
					MimeType:        inc.Audio.MimeType,
					DurationSeconds: inc.Audio.DurationSeconds,
					Provider:        trCfg.Provider,
					Model:           trCfg.Model,
				}
				audioCopy := *inc.Audio
				audioCopy.Data = append([]byte(nil), inc.Audio.Data...)
				launchAsyncAudio = &audioCopy
			}
		}
	}

	// Zero incoming transient audio bytes in RAM immediately after event preparation
	// (async transcription, when active, operates on its own isolated copy and zeros it upon completion).
	if inc.Audio != nil && len(inc.Audio.Data) > 0 {
		for i := range inc.Audio.Data {
			inc.Audio.Data[i] = 0
		}
		inc.Audio.Data = nil
	}

	// 3. Enforce Zero-Media output policy when enabled.
	if zmEnabled {
		applyZeroMediaPolicy(&evt, stripAttachments, placeholder)
	}

	// 4. Pure-regex password and credential redaction BEFORE persistence/delivery.
	if redactor != nil && redactor.Enabled() {
		redactor.RedactEvent(&evt)
	}

	// 5. Enqueue / dispatch event.
	if m.dispatcher == nil {
		return errors.New("sources: dispatcher is nil")
	}
	if _, err := m.dispatcher.Enqueue(ctx, evt); err != nil {
		return err
	}
	if ent != nil {
		ent.captured.Add(1)
	}

	// 6. Launch background transcription for async two-phase correlation.
	if launchAsyncAudio != nil {
		m.spawnAsyncTranscription(evt, launchAsyncAudio, trCfg, redactor)
	}
	return nil
}

func (m *Manager) spawnAsyncTranscription(
	origEvt event.Event,
	audio *event.AudioPayload,
	trCfg config.TranscriptionConfig,
	redactor *redact.Redactor,
) {
	m.mu.RLock()
	baseCtx := m.baseCtx
	m.mu.RUnlock()
	if baseCtx == nil {
		baseCtx = context.Background()
	}

	m.transcribeWg.Add(1)
	go func() {
		defer m.transcribeWg.Done()
		// Zero transient audio bytes in memory once transcription finishes.
		defer func() {
			for i := range audio.Data {
				audio.Data[i] = 0
			}
			audio.Data = nil
		}()

		select {
		case m.transcribeSem <- struct{}{}:
			defer func() { <-m.transcribeSem }()
		case <-baseCtx.Done():
			return
		}

		trBackend, err := transcribe.NewWithEngine(trCfg, m.whisperEngine)
		if err != nil || trBackend == nil {
			return
		}
		trCtx, cancel := context.WithTimeout(baseCtx, trCfg.EffectiveTimeout())
		res, trErr := trBackend.Transcribe(trCtx, audio.Data, audio.MimeType, audio.FileName)
		cancel()

		followUp := event.Event{
			ChannelType:     origEvt.ChannelType,
			ChannelID:       origEvt.ChannelID,
			EventType:       event.EventMessageTranscribed,
			MessageID:       origEvt.MessageID + ":transcript",
			TargetMessageID: origEvt.MessageID,
			ThreadID:        origEvt.ThreadID,
			IsGroup:         origEvt.IsGroup,
			Subject:         origEvt.Subject,
			Direction:       origEvt.Direction,
			SenderID:        origEvt.SenderID,
			SenderName:      origEvt.SenderName,
			OccurredAt:      origEvt.OccurredAt,
			TranscribedAt:   event.FormatTimestamp(time.Now().UTC()),
		}

		if trErr != nil {
			if !trCfg.ShouldEmitOnError() {
				m.logger.Warn("async transcription failed", "channel_id", origEvt.ChannelID, "message_id", origEvt.MessageID, "err", trErr)
				return
			}
			followUp.Transcription = &event.TranscriptionInfo{
				Status:          event.TranscriptionFailed,
				MimeType:        audio.MimeType,
				DurationSeconds: audio.DurationSeconds,
				Provider:        trCfg.Provider,
				Model:           trCfg.Model,
				Error:           trErr.Error(),
			}
		} else {
			followUp.Transcript = res.Text
			if trCfg.EffectiveMode() == config.TranscribeModeFillBody {
				followUp.BodyText = res.Text
			}
			followUp.Transcription = &event.TranscriptionInfo{
				Status:          event.TranscriptionCompleted,
				Language:        res.Language,
				MimeType:        audio.MimeType,
				DurationSeconds: audio.DurationSeconds,
				Provider:        res.Provider,
				Model:           res.Model,
			}
		}

		if redactor != nil && redactor.Enabled() {
			redactor.RedactEvent(&followUp)
		}
		if _, err := m.dispatcher.Enqueue(baseCtx, followUp); err != nil {
			m.logger.Warn("failed to enqueue message.transcribed", "channel_id", origEvt.ChannelID, "err", err)
		}
	}()
}

func applyTranscriptToBody(evt *event.Event, text, mode string) {
	if mode != config.TranscribeModeFillBody || strings.TrimSpace(text) == "" {
		return
	}
	if strings.TrimSpace(evt.BodyText) == "" {
		evt.BodyText = text
	} else {
		evt.BodyText = strings.TrimSpace(evt.BodyText) + "\n[Audio]: " + text
	}
}

func applyZeroMediaPolicy(evt *event.Event, stripAttachments, placeholder bool) {
	evt.AudioURL = ""
	evt.AudioBase64 = ""
	evt.AudioMime = ""
	if placeholder && strings.TrimSpace(evt.BodyText) == "" && strings.TrimSpace(evt.Transcript) == "" && len(evt.Attachments) > 0 {
		kind := strings.TrimSpace(evt.Attachments[0].Kind)
		if kind == "" {
			kind = "media"
		}
		evt.BodyText = "[" + kind + "]"
	}
	if stripAttachments {
		evt.Attachments = nil
	}
}
