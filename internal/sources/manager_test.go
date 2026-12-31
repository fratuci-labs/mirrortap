package sources

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/event"
	"github.com/fratuci-labs/mirrortap/internal/outbox"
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
				{Kind: "audio", MimeType: "audio/ogg; codecs=opus", SizeBytes: 1200, DurationSeconds: 7},
			},
		},
		Audio: &event.AudioPayload{
			Data:            []byte("fake-opus-payload"),
			MimeType:        "audio/ogg; codecs=opus",
			FileName:        "voice.ogg",
			DurationSeconds: 7,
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
	if created.AudioURL != "" || created.AudioMime != "" || len(created.Attachments) != 0 {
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
