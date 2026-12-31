package slack

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/event"
	"github.com/fratuci-labs/mirrortap/internal/storage"
)

// Options configures a passive Slack connector (Socket Mode WebSocket + REST cursor polling).
type Options struct {
	Cursors       storage.CursorStore
	NeedAudio     func() bool
	VoiceOnly     func() bool
	AudioMaxBytes func() int64
}

// Source implements strictly read-only Slack capture via Socket Mode WebSocket (xapp- token)
// and/or passive REST conversations.history cursor polling. Never posts messages or marks channels read.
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

	baseCtx context.Context
	stopCh  chan struct{}
	wg      sync.WaitGroup
}

// New constructs a passive Slack source.
func New(cfg config.ChannelConfig, opts Options) (*Source, error) {
	cfg.Driver = config.DriverSlack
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
			Driver:      config.DriverSlack,
			ChannelType: event.ChannelSlack,
			Enabled:     cfg.Enabled,
			Status:      "disconnected",
		},
	}, nil
}

func (s *Source) ID() string     { return s.cfg.ID }
func (s *Source) Driver() string { return config.DriverSlack }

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

	if !cfg.Enabled {
		return nil
	}

	// Socket Mode real-time WebSocket when AppToken (xapp-...) is configured.
	if cfg.Credentials.ShouldUseGateway() && strings.TrimSpace(cfg.Credentials.AppToken) != "" {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.runSocketModeSupervisor(ctx, stopCh)
		}()
		return nil
	}

	// Passive REST polling when BotToken + AllowChats are configured.
	if strings.TrimSpace(cfg.Credentials.BotToken) != "" && len(cfg.Filters.AllowChats) > 0 {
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
	cfg.Driver = config.DriverSlack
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

type slackFile struct {
	ID                 string `json:"id"`
	Name               string `json:"name"`
	Subtype            string `json:"subtype,omitempty"`
	Mimetype           string `json:"mimetype"`
	Size               int64  `json:"size"`
	DurationMS         int    `json:"duration_ms,omitempty"`
	URLPrivateDownload string `json:"url_private_download"`
	URLPrivate         string `json:"url_private"`
}

type slackEventCallback struct {
	Type    string `json:"type"`
	EventID string `json:"event_id"`
	Event   struct {
		Type        string      `json:"type"`
		Subtype     string      `json:"subtype"`
		Channel     string      `json:"channel"`
		ChannelType string      `json:"channel_type"`
		User        string      `json:"user"`
		BotID       string      `json:"bot_id"`
		Text        string      `json:"text"`
		TS          string      `json:"ts"`
		ThreadTS    string      `json:"thread_ts"`
		DeletedTS   string      `json:"deleted_ts"`
		Files       []slackFile `json:"files,omitempty"`
		Message     *struct {
			User  string      `json:"user"`
			Text  string      `json:"text"`
			TS    string      `json:"ts"`
			BotID string      `json:"bot_id"`
			Files []slackFile `json:"files,omitempty"`
		} `json:"message,omitempty"`
	} `json:"event"`
}

// PollOnce queries conversations.history passively using per-channel ts cursors persisted in SQLite.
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
		baseURL = "https://slack.com/api"
	}

	for _, rawCh := range cfg.Filters.AllowChats {
		chID := strings.TrimPrefix(strings.TrimSpace(rawCh), "sl:")
		if chID == "" {
			continue
		}
		scope := "slack:channel:" + chID
		oldest := ""
		if s.cursors != nil {
			oldest, _ = s.cursors.GetCursor(cfg.ID, scope)
		}
		reqURL := fmt.Sprintf("%s/conversations.history?channel=%s&limit=50", baseURL, url.QueryEscape(chID))
		if oldest != "" {
			reqURL += "&oldest=" + url.QueryEscape(oldest)
		}
		req, rErr := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
		if rErr != nil {
			return accepted, filtered, rErr
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, dErr := s.httpClient.Do(req)
		if dErr != nil {
			return accepted, filtered, dErr
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return accepted, filtered, fmt.Errorf("slack: conversations.history http %d", resp.StatusCode)
		}
		var hist struct {
			OK       bool   `json:"ok"`
			Error    string `json:"error"`
			Messages []struct {
				Subtype  string      `json:"subtype"`
				User     string      `json:"user"`
				BotID    string      `json:"bot_id"`
				Text     string      `json:"text"`
				TS       string      `json:"ts"`
				ThreadTS string      `json:"thread_ts"`
				Files    []slackFile `json:"files,omitempty"`
			} `json:"messages"`
		}
		if uErr := json.Unmarshal(body, &hist); uErr != nil {
			return accepted, filtered, uErr
		}
		if !hist.OK {
			return accepted, filtered, fmt.Errorf("slack api error: %s", hist.Error)
		}

		msgs := hist.Messages
		sort.Slice(msgs, func(i, j int) bool { return msgs[i].TS < msgs[j].TS })
		for _, m := range msgs {
			if m.TS == "" || (oldest != "" && m.TS <= oldest) {
				continue
			}
			chType := "channel"
			if strings.HasPrefix(chID, "D") {
				chType = "im"
			}
			var cb slackEventCallback
			cb.Type = "event_callback"
			cb.Event.Type = "message"
			cb.Event.Subtype = m.Subtype
			cb.Event.Channel = chID
			cb.Event.ChannelType = chType
			cb.Event.User = m.User
			cb.Event.BotID = m.BotID
			cb.Event.Text = m.Text
			cb.Event.TS = m.TS
			cb.Event.ThreadTS = m.ThreadTS
			cb.Event.Files = m.Files

			ok, iErr := s.ingestCallback(ctx, cb)
			if iErr != nil {
				return accepted, filtered, iErr
			}
			if ok {
				accepted++
			} else {
				filtered++
			}
			if s.cursors != nil {
				_ = s.cursors.SetCursor(cfg.ID, scope, m.TS)
			}
		}
	}
	return accepted, filtered, nil
}

func (s *Source) ingestCallback(ctx context.Context, cb slackEventCallback) (bool, error) {
	s.mu.RLock()
	cfg := s.cfg
	emit := s.emit
	s.mu.RUnlock()
	if !cfg.Enabled || emit == nil || cb.Event.Type != "message" {
		return false, nil
	}

	ch := strings.TrimSpace(cb.Event.Channel)
	if ch == "" {
		return false, nil
	}
	isGroup := cb.Event.ChannelType != "im" && !strings.HasPrefix(ch, "D")
	if allowed, _ := event.EvaluateFilter(event.ChannelSlack, cfg.Filters, event.FilterCandidate{
		ThreadID: "sl:" + ch,
		IsGroup:  isGroup,
	}); !allowed {
		return false, nil
	}

	threadID := "sl:" + ch
	if cb.Event.ThreadTS != "" {
		threadID = "sl:" + ch + ":" + cb.Event.ThreadTS
	}

	evType := event.EventMessageCreated
	body := cb.Event.Text
	msgTS := cb.Event.TS
	targetID := ""
	user := cb.Event.User
	botID := cb.Event.BotID
	files := cb.Event.Files

	switch cb.Event.Subtype {
	case "message_changed":
		evType = event.EventMessageEdited
		if cb.Event.Message != nil {
			body = cb.Event.Message.Text
			targetID = ch + ":" + cb.Event.Message.TS
			user = cb.Event.Message.User
			botID = cb.Event.Message.BotID
			if len(cb.Event.Message.Files) > 0 {
				files = cb.Event.Message.Files
			}
		}
	case "message_deleted":
		evType = event.EventMessageDeleted
		body = ""
		targetID = ch + ":" + cb.Event.DeletedTS
	}

	voiceOnly := s.isVoiceOnly()
	maxB := s.effectiveAudioMaxBytes()

	var atts []event.Attachment
	var audioURL string
	var audioAtt event.Attachment
	hasVoice := false
	for _, f := range files {
		mt := strings.TrimSpace(f.Mimetype)
		if mt == "" {
			mt = "application/octet-stream"
		}
		kind := classifyMime(mt)
		lowName := strings.ToLower(strings.TrimSpace(f.Name))
		isVoice := kind == "audio" && (strings.EqualFold(strings.TrimSpace(f.Subtype), "slack_audio") ||
			strings.HasPrefix(lowName, "audio_message") ||
			strings.HasPrefix(lowName, "voice_message"))
		if isVoice {
			hasVoice = true
		}
		durSec := 0
		if f.DurationMS > 0 {
			durSec = f.DurationMS / 1000
		}
		att := event.Attachment{
			Kind:            kind,
			MimeType:        mt,
			FileName:        f.Name,
			SizeBytes:       f.Size,
			DurationSeconds: durSec,
			IsVoice:         isVoice,
		}
		atts = append(atts, att)
		if kind == "audio" && audioURL == "" {
			if (!voiceOnly || isVoice) && (f.Size <= 0 || f.Size <= maxB) {
				dl := strings.TrimSpace(f.URLPrivateDownload)
				if dl == "" {
					dl = strings.TrimSpace(f.URLPrivate)
				}
				if dl != "" {
					audioURL = dl
					audioAtt = att
				}
			}
		}
	}

	dir := event.DirectionInbound
	if botID != "" || cb.Event.Subtype == "bot_message" {
		dir = event.DirectionOutbound
		if user == "" {
			user = "bot:" + botID
		}
	}

	ev := event.Event{
		ChannelType:     event.ChannelSlack,
		ChannelID:       cfg.ID,
		EventType:       evType,
		MessageID:       ch + ":" + msgTS,
		TargetMessageID: targetID,
		ThreadID:        threadID,
		IsGroup:         isGroup,
		Subject:         "",
		Direction:       dir,
		SenderID:        user,
		SenderName:      "",
		BodyText:        body,
		OccurredAt:      event.FormatTimestamp(parseSlackTS(msgTS)),
		IsVoice:         hasVoice,
		Attachments:     atts,
	}

	var audio *event.AudioPayload
	if audioURL != "" && evType == event.EventMessageCreated && s.needAudio != nil && s.needAudio() {
		if data, dlErr := s.downloadAudio(ctx, cfg, audioURL); dlErr == nil && len(data) > 0 {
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
	if s.cursors != nil && msgTS != "" {
		_ = s.cursors.SetCursor(cfg.ID, "slack:channel:"+ch, msgTS)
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

func (s *Source) downloadAudio(ctx context.Context, cfg config.ChannelConfig, rawURL string) ([]byte, error) {
	maxB := s.effectiveAudioMaxBytes()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	if tok := strings.TrimSpace(cfg.Credentials.BotToken); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("slack audio http %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxB+1))
	if err != nil || int64(len(data)) > maxB {
		return nil, errors.New("slack audio oversized or failed")
	}
	return data, nil
}

func parseSlackTS(ts string) time.Time {
	parts := strings.SplitN(ts, ".", 2)
	if sec, err := strconv.ParseInt(parts[0], 10, 64); err == nil && sec > 0 {
		return time.Unix(sec, 0).UTC()
	}
	return time.Now().UTC()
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
