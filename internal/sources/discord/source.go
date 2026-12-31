package discord

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/event"
	"github.com/fratuci-labs/mirrortap/internal/storage"
)

// Options configures a passive Discord connector (Gateway WebSocket + optional REST cursor polling).
type Options struct {
	Cursors       storage.CursorStore
	NeedAudio     func() bool
	VoiceOnly     func() bool
	AudioMaxBytes func() int64
}

// Source implements strictly read-only Discord capture via Gateway v10 WebSocket
// and optional passive REST cursor polling. It NEVER sends messages, reactions, or typing indicators.
type Source struct {
	mu            sync.RWMutex
	cfg           config.ChannelConfig
	cursors       storage.CursorStore
	needAudio     func() bool
	voiceOnly     func() bool
	audioMaxBytes func() int64
	emit          event.EventSink
	httpClient    *http.Client
	status        event.SourceStatus
	botUserID     string

	baseCtx context.Context
	stopCh  chan struct{}
	wg      sync.WaitGroup
}

// New constructs a passive Discord source.
func New(cfg config.ChannelConfig, opts Options) (*Source, error) {
	cfg.Driver = config.DriverDiscord
	if err := config.ValidateChannel(&cfg); err != nil {
		return nil, err
	}
	return &Source{
		cfg:           cfg,
		cursors:       opts.Cursors,
		needAudio:     opts.NeedAudio,
		voiceOnly:     opts.VoiceOnly,
		audioMaxBytes: opts.AudioMaxBytes,
		httpClient:    &http.Client{Timeout: 20 * time.Second},
		status: event.SourceStatus{
			ChannelID:   cfg.ID,
			Label:       cfg.Label,
			Driver:      config.DriverDiscord,
			ChannelType: event.ChannelDiscord,
			Enabled:     cfg.Enabled,
			Status:      "disconnected",
		},
	}, nil
}

func (s *Source) ID() string     { return s.cfg.ID }
func (s *Source) Driver() string { return config.DriverDiscord }

func (s *Source) Status() event.SourceStatus {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := s.status
	st.ChannelID = s.cfg.ID
	st.Label = s.cfg.Label
	st.Enabled = s.cfg.Enabled
	if !s.cfg.Enabled {
		st.Status = "paused"
	}
	return st
}

func (s *Source) Start(ctx context.Context, emit event.EventSink) error {
	s.mu.Lock()
	s.emit = emit
	s.baseCtx = ctx
	if s.stopCh != nil {
		s.mu.Unlock()
		return nil
	}
	cfg := s.cfg
	stopCh := make(chan struct{})
	s.stopCh = stopCh
	s.mu.Unlock()

	if !cfg.Enabled || strings.TrimSpace(cfg.Credentials.BotToken) == "" {
		return nil
	}

	if cfg.Credentials.ShouldUseGateway() {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.runGatewaySupervisor(ctx, stopCh)
		}()
		return nil
	}

	// Passive REST polling mode when Gateway is disabled.
	if len(cfg.Filters.AllowChats) > 0 {
		interval := time.Duration(cfg.Credentials.PollIntervalSec) * time.Second
		if interval < 3*time.Second {
			interval = 15 * time.Second
		}
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				_, _, err := s.PollOnce(ctx)
				s.mu.Lock()
				if err != nil {
					s.status.Status = "error"
					s.status.LastError = err.Error()
				} else {
					s.status.Status = "connected"
					s.status.LastError = ""
				}
				s.mu.Unlock()
				select {
				case <-ctx.Done():
					return
				case <-stopCh:
					return
				case <-ticker.C:
				}
			}
		}()
	}
	return nil
}

func (s *Source) Stop(_ context.Context) error {
	s.mu.Lock()
	stopCh := s.stopCh
	s.stopCh = nil
	s.mu.Unlock()
	if stopCh != nil {
		close(stopCh)
	}
	s.wg.Wait()
	return nil
}

func (s *Source) UpdateConfig(cfg config.ChannelConfig) error {
	cfg.Driver = config.DriverDiscord
	if err := config.ValidateChannel(&cfg); err != nil {
		return err
	}
	s.mu.Lock()
	s.cfg = cfg
	emit := s.emit
	baseCtx := s.baseCtx
	s.mu.Unlock()
	if emit != nil && baseCtx != nil {
		_ = s.Stop(context.Background())
		_ = s.Start(baseCtx, emit)
	}
	return nil
}

type discordMessage struct {
	ID              string `json:"id"`
	ChannelID       string `json:"channel_id"`
	ChannelName     string `json:"channel_name,omitempty"`
	GuildID         string `json:"guild_id,omitempty"`
	Content         string `json:"content"`
	Flags           int    `json:"flags,omitempty"`
	Timestamp       string `json:"timestamp,omitempty"`
	EditedTimestamp string `json:"edited_timestamp,omitempty"`
	Author          struct {
		ID         string `json:"id"`
		Username   string `json:"username"`
		GlobalName string `json:"global_name,omitempty"`
		Bot        bool   `json:"bot"`
	} `json:"author"`
	Attachments []struct {
		ID          string  `json:"id"`
		Filename    string  `json:"filename"`
		ContentType string  `json:"content_type"`
		Size        int64   `json:"size"`
		URL         string  `json:"url"`
		DurationSec float64 `json:"duration_secs,omitempty"`
		Waveform    string  `json:"waveform,omitempty"`
	} `json:"attachments,omitempty"`
}

// PollOnce passively polls Discord REST channel history using persisted snowflake cursors.
func (s *Source) PollOnce(ctx context.Context) (accepted int, filtered int, err error) {
	s.mu.RLock()
	cfg := s.cfg
	s.mu.RUnlock()
	token := strings.TrimSpace(cfg.Credentials.BotToken)
	if !cfg.Enabled || token == "" || len(cfg.Filters.AllowChats) == 0 {
		return 0, 0, nil
	}
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.Credentials.APIBaseURL), "/")
	if baseURL == "" {
		baseURL = "https://discord.com/api/v10"
	}

	for _, rawCh := range cfg.Filters.AllowChats {
		chID := strings.TrimPrefix(strings.TrimSpace(rawCh), "dc:")
		if chID == "" {
			continue
		}
		scope := "discord:channel:" + chID
		after := ""
		if s.cursors != nil {
			after, _ = s.cursors.GetCursor(cfg.ID, scope)
		}
		reqURL := fmt.Sprintf("%s/channels/%s/messages?limit=50", baseURL, chID)
		if after != "" {
			reqURL += "&after=" + after
		}
		req, rErr := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
		if rErr != nil {
			return accepted, filtered, rErr
		}
		req.Header.Set("Authorization", "Bot "+token)
		resp, dErr := s.httpClient.Do(req)
		if dErr != nil {
			return accepted, filtered, dErr
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return accepted, filtered, fmt.Errorf("discord: messages http %d", resp.StatusCode)
		}
		var msgs []discordMessage
		if uErr := json.Unmarshal(body, &msgs); uErr != nil {
			return accepted, filtered, uErr
		}
		for i := len(msgs) - 1; i >= 0; i-- {
			m := msgs[i]
			if m.ChannelID == "" {
				m.ChannelID = chID
			}
			if m.GuildID == "" {
				m.GuildID = "guild"
			}
			ok, pErr := s.ingestMessage(ctx, "MESSAGE_CREATE", m)
			if pErr != nil {
				return accepted, filtered, pErr
			}
			if ok {
				accepted++
			} else {
				filtered++
			}
			if s.cursors != nil && m.ID != "" {
				_ = s.cursors.SetCursor(cfg.ID, scope, m.ID)
			}
		}
	}
	return accepted, filtered, nil
}

func (s *Source) ingestMessage(ctx context.Context, dispatchType string, m discordMessage) (bool, error) {
	s.mu.RLock()
	cfg := s.cfg
	emit := s.emit
	botUID := s.botUserID
	s.mu.RUnlock()
	if !cfg.Enabled || emit == nil {
		return false, nil
	}
	if m.ChannelID == "" || m.ID == "" {
		return false, errors.New("discord: channel_id and id are required")
	}

	threadID := "dc:" + m.ChannelID
	isGroup := m.GuildID != ""
	if allowed, _ := event.EvaluateFilter(event.ChannelDiscord, cfg.Filters, event.FilterCandidate{
		ThreadID:  threadID,
		IsGroup:   isGroup,
		ChatTitle: m.ChannelName,
	}); !allowed {
		return false, nil
	}

	evType := event.EventMessageCreated
	extMsgID := m.ChannelID + ":" + m.ID
	targetID := ""
	switch strings.ToUpper(dispatchType) {
	case "MESSAGE_UPDATE":
		evType = event.EventMessageEdited
		targetID = extMsgID
	case "MESSAGE_DELETE":
		evType = event.EventMessageDeleted
		targetID = extMsgID
		m.Content = ""
	}

	const discordFlagIsVoiceMessage = 1 << 13
	voiceOnly := s.isVoiceOnly()
	maxB := s.effectiveAudioMaxBytes()

	var atts []event.Attachment
	var audioURL string
	var audioAtt event.Attachment
	hasVoice := false
	for _, a := range m.Attachments {
		mt := strings.TrimSpace(a.ContentType)
		if mt == "" {
			mt = "application/octet-stream"
		}
		kind := classifyMime(mt)
		isVoice := kind == "audio" && ((m.Flags&discordFlagIsVoiceMessage) != 0 ||
			strings.TrimSpace(a.Waveform) != "" ||
			(a.DurationSec > 0 && !isPlainAudioFileExt(a.Filename)))
		if isVoice {
			hasVoice = true
		}
		att := event.Attachment{
			Kind:            kind,
			MimeType:        mt,
			FileName:        a.Filename,
			SizeBytes:       a.Size,
			DurationSeconds: int(a.DurationSec),
			IsVoice:         isVoice,
		}
		atts = append(atts, att)
		if kind == "audio" && audioURL == "" && strings.TrimSpace(a.URL) != "" {
			if (!voiceOnly || isVoice) && (a.Size <= 0 || a.Size <= maxB) {
				audioURL = strings.TrimSpace(a.URL)
				audioAtt = att
			}
		}
	}

	dir := event.DirectionInbound
	if (botUID != "" && m.Author.ID == botUID) || m.Author.Bot {
		dir = event.DirectionOutbound
	}
	senderName := strings.TrimSpace(m.Author.GlobalName)
	if senderName == "" {
		senderName = strings.TrimSpace(m.Author.Username)
	}
	occ := time.Now().UTC()
	tsRaw := m.Timestamp
	if evType == event.EventMessageEdited && m.EditedTimestamp != "" {
		tsRaw = m.EditedTimestamp
	}
	if tsRaw != "" {
		if t, err := time.Parse(time.RFC3339, tsRaw); err == nil {
			occ = t.UTC()
		}
	}

	ev := event.Event{
		ChannelType:     event.ChannelDiscord,
		ChannelID:       cfg.ID,
		EventType:       evType,
		MessageID:       extMsgID,
		TargetMessageID: targetID,
		ThreadID:        threadID,
		IsGroup:         isGroup,
		Subject:         m.ChannelName,
		Direction:       dir,
		SenderID:        m.Author.ID,
		SenderName:      senderName,
		BodyText:        m.Content,
		OccurredAt:      event.FormatTimestamp(occ),
		IsVoice:         hasVoice,
		Attachments:     atts,
	}

	var audio *event.AudioPayload
	if audioURL != "" && evType == event.EventMessageCreated && s.needAudio != nil && s.needAudio() {
		if data, dlErr := s.downloadAudio(ctx, audioURL); dlErr == nil && len(data) > 0 {
			audio = &event.AudioPayload{
				Data:            data,
				MimeType:        audioAtt.MimeType,
				FileName:        audioAtt.FileName,
				DurationSeconds: audioAtt.DurationSeconds,
				IsVoice:         audioAtt.IsVoice,
			}
		}
	}

	if err := emit(ctx, event.IncomingEvent{Event: ev, Audio: audio}); err != nil {
		return false, err
	}
	return true, nil
}

func (s *Source) isVoiceOnly() bool {
	if s.voiceOnly == nil {
		return true
	}
	return s.voiceOnly()
}

func (s *Source) effectiveAudioMaxBytes() int64 {
	if s.audioMaxBytes != nil {
		if m := s.audioMaxBytes(); m > 0 {
			return m
		}
	}
	return 5 << 20
}

func isPlainAudioFileExt(name string) bool {
	low := strings.ToLower(strings.TrimSpace(name))
	for _, ext := range []string{".mp3", ".wav", ".flac", ".m4a", ".aac"} {
		if strings.HasSuffix(low, ext) {
			return true
		}
	}
	return false
}

func (s *Source) downloadAudio(ctx context.Context, rawURL string) ([]byte, error) {
	maxB := s.effectiveAudioMaxBytes()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("discord audio http %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxB+1))
	if err != nil || int64(len(data)) > maxB {
		return nil, errors.New("discord audio oversized or failed")
	}
	return data, nil
}

func classifyMime(mt string) string {
	low := strings.ToLower(mt)
	switch {
	case strings.HasPrefix(low, "audio/"):
		return "audio"
	case strings.HasPrefix(low, "image/"):
		return "image"
	case strings.HasPrefix(low, "video/"):
		return "video"
	default:
		return "document"
	}
}
