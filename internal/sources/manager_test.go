package sources

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/event"
	"github.com/fratuci-labs/mirrortap/internal/outbox"
	"github.com/fratuci-labs/mirrortap/internal/storage"
	"github.com/fratuci-labs/mirrortap/internal/webhook"
)

func TestManagerAsyncTranscriptionZeroMediaAndRedaction(t *testing.T) {
	// 1. Mock speech-to-text server returning a transcript containing a password!
	sttSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"text":"Minha senha é: SegredoAudio99","language":"pt"}`))
	}))
	defer sttSrv.Close()

	// 2. Mock webhook receiver capturing the two correlated events.
	var mu sync.Mutex
	var received []event.Event
	var idempKeys []string
	doneCh := make(chan struct{}, 2)

	whSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var ev event.Event
		_ = json.Unmarshal(raw, &ev)
		mu.Lock()
		received = append(received, ev)
		idempKeys = append(idempKeys, r.Header.Get("Idempotency-Key"))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		doneCh <- struct{}{}
	}))
	defer whSrv.Close()

	cfg := config.DefaultConfig()
	cfg.Webhook.URL = whSrv.URL
	cfg.Webhook.Secret = "wh-secret"
	cfg.Delivery.Mode = config.DeliveryModePassthrough
	cfg.ZeroMedia.Enabled = event.BoolPtr(true)
	cfg.ZeroMedia.StripAttachments = event.BoolPtr(true)
	cfg.Transcription = config.TranscriptionConfig{
		Enabled:      true,
		Provider:     config.TranscribeProviderOpenAI,
		DispatchMode: config.TranscribeDispatchAsync,
		EndpointURL:  sttSrv.URL,
		Model:        "whisper-1",
	}
	cfg.Redaction.Enabled = event.BoolPtr(true)

	var mgr *Manager
	disp := outbox.NewDispatcher(nil, webhook.NewClient("test"), cfg.Delivery, func(chID string) config.WebhookConfig {
		return mgr.ResolveWebhook(chID)
	})
	var err error
	mgr, err = NewManager(cfg, nil, nil, disp, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	disp.Start(ctx)
	defer disp.Stop()
	_ = mgr.Start(ctx)
	defer mgr.Stop(ctx)

	inc := event.IncomingEvent{
		Event: event.Event{
			ChannelType: event.ChannelWhatsApp,
			ChannelID:   "ch_main",
			EventType:   event.EventMessageCreated,
			MessageID:   "3EB0VOICE",
			ThreadID:    "5511999990000@s.whatsapp.net",
			Direction:   event.DirectionInbound,
			SenderID:    "5511999990000",
			SenderName:  "Bob",
			OccurredAt:  "2026-12-31T12:00:00Z",
			Attachments: []event.Attachment{
				{Kind: "audio", MimeType: "audio/ogg; codecs=opus", SizeBytes: 1200, DurationSeconds: 7, IsVoice: true},
			},
		},
		Audio: &event.AudioPayload{
			Data:            []byte("fake-opus-payload"),
			MimeType:        "audio/ogg; codecs=opus",
			FileName:        "voice.ogg",
			DurationSeconds: 7,
			IsVoice:         true,
		},
	}

	if err := mgr.HandleIncoming(ctx, inc); err != nil {
		t.Fatalf("HandleIncoming: %v", err)
	}

	for i := 0; i < 2; i++ {
		select {
		case <-doneCh:
		case <-time.After(3 * time.Second):
			t.Fatalf("timeout waiting for event #%d", i+1)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 2 {
		t.Fatalf("expected 2 events (created + transcribed), got %d", len(received))
	}

	var created, transcribed *event.Event
	for i := range received {
		switch received[i].EventType {
		case event.EventMessageCreated:
			created = &received[i]
		case event.EventMessageTranscribed:
			transcribed = &received[i]
		}
	}
	if created == nil || transcribed == nil {
		t.Fatalf("expected both message.created and message.transcribed, got %+v", received)
	}

	// Verify Zero-Media on created event + pending transcription status
	if created.AudioURL != "" || created.AudioBase64 != "" || created.AudioMime != "" || len(created.Attachments) != 0 {
		t.Fatalf("expected zero media in created event, got %+v", created)
	}
	if created.Transcription == nil || created.Transcription.Status != event.TranscriptionPending {
		t.Fatalf("expected pending transcription metadata on created event, got %+v", created.Transcription)
	}

	// Verify correlation + redaction on transcribed event
	if transcribed.TargetMessageID != "3EB0VOICE" {
		t.Fatalf("expected target_message_id=3EB0VOICE, got %q", transcribed.TargetMessageID)
	}
	if transcribed.OccurredAt != created.OccurredAt {
		t.Fatalf("expected original occurred_at preserved, got %q vs %q", transcribed.OccurredAt, created.OccurredAt)
	}
	if transcribed.Transcription == nil || transcribed.Transcription.Status != event.TranscriptionCompleted {
		t.Fatalf("expected completed transcription status, got %+v", transcribed.Transcription)
	}
	if strings.Contains(transcribed.BodyText, "SegredoAudio99") || strings.Contains(transcribed.Transcript, "SegredoAudio99") {
		t.Fatalf("password leaked in transcript: body=%q transcript=%q", transcribed.BodyText, transcribed.Transcript)
	}
	if !strings.Contains(transcribed.BodyText, "[REDACTED:password_kv]") {
		t.Fatalf("expected redacted marker in transcript body, got %q", transcribed.BodyText)
	}
}

func TestManagerPassthroughVoiceBase64ZeroDiskAndLimits(t *testing.T) {
	var mu sync.Mutex
	var received []event.Event
	doneCh := make(chan struct{}, 4)

	whSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var ev event.Event
		_ = json.Unmarshal(raw, &ev)
		mu.Lock()
		received = append(received, ev)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		doneCh <- struct{}{}
	}))
	defer whSrv.Close()

	dataDir := t.TempDir()
	st, err := storage.Open(filepath.Join(dataDir, "mirrortap.sqlite"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer st.Close()

	// Use pure DefaultConfig() (passthrough + send_voice_base64=true + voice_only=true + max_bytes=5 MiB)
	cfg := config.DefaultConfig()
	cfg.DataDir = dataDir
	cfg.Webhook.URL = whSrv.URL

	var mgr *Manager
	disp := outbox.NewDispatcher(st.DB(), webhook.NewClient("test"), cfg.Delivery, func(chID string) config.WebhookConfig {
		return mgr.ResolveWebhook(chID)
	})
	mgr, err = NewManager(cfg, st, nil, disp, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	disp.Start(ctx)
	defer disp.Stop()
	_ = mgr.Start(ctx)
	defer mgr.Stop(ctx)

	// Verify needsAudioBytes is true by default (even with EnableAudioRelay=false and Transcription=false!)
	if !mgr.needsAudioBytes("ch_wa") {
		t.Fatal("expected needsAudioBytes=true by default when send_voice_base64=true")
	}

	// 1. Valid WhatsApp PTT voice note (<= 5 MiB)
	rawOpus := []byte("OggS-PTT-VOICE-NOTE")
	opusBuf := append([]byte(nil), rawOpus...)
	err = mgr.HandleIncoming(ctx, event.IncomingEvent{
		Event: event.Event{
			ChannelType: event.ChannelWhatsApp,
			ChannelID:   "ch_wa",
			EventType:   event.EventMessageCreated,
			MessageID:   "WA_PTT_1",
			ThreadID:    "5511999990000@s.whatsapp.net",
			Direction:   event.DirectionInbound,
			SenderID:    "5511999990000",
			OccurredAt:  "2026-12-31T12:00:00Z",
			IsVoice:     true,
			Attachments: []event.Attachment{{Kind: "audio", MimeType: "audio/ogg; codecs=opus", SizeBytes: int64(len(rawOpus)), DurationSeconds: 4, IsVoice: true}},
		},
		Audio: &event.AudioPayload{
			Data:            opusBuf,
			MimeType:        "audio/ogg; codecs=opus",
			FileName:        "voice.ogg",
			DurationSeconds: 4,
			IsVoice:         true,
		},
	})
	if err != nil {
		t.Fatalf("HandleIncoming PTT: %v", err)
	}
	// Verify transient opusBuf bytes in RAM were zeroed immediately!
	for i, b := range opusBuf {
		if b != 0 {
			t.Fatalf("expected transient audio byte[%d] zeroed in RAM, got %d", i, b)
		}
	}

	// 2. Non-voice MP3 attachment (IsVoice = false) -> must NOT include audio_base64
	_ = mgr.HandleIncoming(ctx, event.IncomingEvent{
		Event: event.Event{
			ChannelType: event.ChannelWhatsApp,
			ChannelID:   "ch_wa",
			EventType:   event.EventMessageCreated,
			MessageID:   "WA_MP3_2",
			ThreadID:    "5511999990000@s.whatsapp.net",
			Direction:   event.DirectionInbound,
			SenderID:    "5511999990000",
			OccurredAt:  "2026-12-31T12:01:00Z",
			Attachments: []event.Attachment{{Kind: "audio", MimeType: "audio/mpeg", FileName: "song.mp3", SizeBytes: 1024, IsVoice: false}},
		},
		Audio: &event.AudioPayload{
			Data:     []byte("SHOULD-NOT-BE-SENT"),
			MimeType: "audio/mpeg",
			FileName: "song.mp3",
			IsVoice:  false,
		},
	})

	// 3. Oversized voice note (> 5 MiB) -> must NOT include audio_base64, preserves attachments[]
	bigBuf := make([]byte, (5<<20)+128)
	_ = mgr.HandleIncoming(ctx, event.IncomingEvent{
		Event: event.Event{
			ChannelType: event.ChannelWhatsApp,
			ChannelID:   "ch_wa",
			EventType:   event.EventMessageCreated,
			MessageID:   "WA_BIG_3",
			ThreadID:    "5511999990000@s.whatsapp.net",
			Direction:   event.DirectionInbound,
			SenderID:    "5511999990000",
			OccurredAt:  "2026-12-31T12:02:00Z",
			IsVoice:     true,
			Attachments: []event.Attachment{{Kind: "audio", MimeType: "audio/ogg; codecs=opus", SizeBytes: int64(len(bigBuf)), IsVoice: true}},
		},
		Audio: &event.AudioPayload{
			Data:     bigBuf,
			MimeType: "audio/ogg; codecs=opus",
			FileName: "huge.ogg",
			IsVoice:  true,
		},
	})

	for i := 0; i < 3; i++ {
		select {
		case <-doneCh:
		case <-time.After(3 * time.Second):
			t.Fatalf("timeout waiting for webhook #%d", i+1)
		}
	}

	mu.Lock()
	byID := make(map[string]event.Event, len(received))
	for _, ev := range received {
		byID[ev.MessageID] = ev
	}
	mu.Unlock()

	pttEv := byID["WA_PTT_1"]
	wantB64 := base64.StdEncoding.EncodeToString(rawOpus)
	if !pttEv.IsVoice || pttEv.AudioBase64 != wantB64 || pttEv.AudioMime != "audio/ogg; codecs=opus" || pttEv.AudioURL != "" {
		t.Fatalf("unexpected PTT event: %+v", pttEv)
	}

	mp3Ev := byID["WA_MP3_2"]
	if mp3Ev.IsVoice || mp3Ev.AudioBase64 != "" || len(mp3Ev.Attachments) != 1 {
		t.Fatalf("expected non-PTT MP3 without audio_base64, got %+v", mp3Ev)
	}

	bigEv := byID["WA_BIG_3"]
	if bigEv.AudioBase64 != "" || len(bigEv.Attachments) != 1 {
		t.Fatalf("expected >5 MiB voice note without audio_base64 but preserving attachments[], got %+v", bigEv)
	}

	// Verify ZERO rows written to SQLite outbox_events and ZERO media files written in dataDir
	var outboxRows int
	if err := st.DB().QueryRow(`SELECT COUNT(*) FROM outbox_events`).Scan(&outboxRows); err != nil {
		t.Fatalf("query outbox_events: %v", err)
	}
	if outboxRows != 0 {
		t.Fatalf("expected 0 rows in SQLite outbox_events, got %d", outboxRows)
	}
	entries, _ := os.ReadDir(dataDir)
	for _, ent := range entries {
		if strings.HasSuffix(ent.Name(), ".ogg") || strings.HasSuffix(ent.Name(), ".mp3") || strings.HasSuffix(ent.Name(), ".wav") {
			t.Fatalf("unexpected media file written to disk: %s", ent.Name())
		}
	}

	// Explicitly enabling zero_media.enabled = true must stop audio downloads altogether
	if err := mgr.UpdateGlobalSettings(nil, &config.ZeroMediaConfig{Enabled: event.BoolPtr(true)}, nil, nil, nil); err != nil {
		t.Fatalf("UpdateGlobalSettings zero_media: %v", err)
	}
	if mgr.needsAudioBytes("ch_wa") {
		t.Fatal("expected needsAudioBytes=false when zero_media.enabled=true and transcription=false")
	}
}
