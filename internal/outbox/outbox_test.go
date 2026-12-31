package outbox

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/event"
	"github.com/fratuci-labs/mirrortap/internal/storage"
	"github.com/fratuci-labs/mirrortap/internal/webhook"
)

func TestOutboxDedupRetryAndDeleteOnDelivery(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		if n == 1 {
			http.Error(w, "temporary failure", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	st, err := storage.Open(filepath.Join(t.TempDir(), "test.sqlite"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer st.Close()

	cfg := config.DeliveryConfig{
		Mode:             config.DeliveryModeOutbox,
		DeleteOnDelivery: event.BoolPtr(true),
		MaxAttempts:      5,
		BaseBackoffSec:   1,
		MaxBackoffSec:    2,
	}
	disp := NewDispatcher(st.DB(), webhook.NewClient("test"), cfg, func(string) config.WebhookConfig {
		return config.WebhookConfig{URL: srv.URL, Secret: "sec123"}
	})

	evt := event.Event{
		ChannelType: event.ChannelWhatsApp,
		ChannelID:   "ch_main",
		EventType:   event.EventMessageCreated,
		MessageID:   "m1",
		ThreadID:    "5511999990000@s.whatsapp.net",
		Direction:   event.DirectionInbound,
		SenderID:    "5511999990000",
		BodyText:    "hello",
		OccurredAt:  "2026-12-31T12:00:00Z",
	}

	inserted, err := disp.Enqueue(context.Background(), evt)
	if err != nil || !inserted {
		t.Fatalf("expected first enqueue inserted, got inserted=%v err=%v", inserted, err)
	}
	// Duplicate idempotency_key must be ignored
	inserted2, err := disp.Enqueue(context.Background(), evt)
	if err != nil || inserted2 {
		t.Fatalf("expected duplicate ignored, got inserted=%v err=%v", inserted2, err)
	}

	// First attempt gets 503 -> remains pending with backoff
	if !disp.ProcessOnce(context.Background()) {
		t.Fatal("expected ProcessOnce to process queued item")
	}
	if stats := disp.Stats(); stats.Pending != 1 || stats.FailedAttempts != 1 {
		t.Fatalf("expected 1 pending and 1 failed attempt, got %+v", stats)
	}

	// Force next_attempt_at to now for deterministic retry test
	_, _ = st.DB().Exec(`UPDATE outbox_events SET next_attempt_at = ?`, time.Now().UTC().Add(-time.Second).Format(time.RFC3339Nano))

	// Second attempt succeeds -> row is deleted because DeleteOnDelivery=true
	if !disp.ProcessOnce(context.Background()) {
		t.Fatal("expected ProcessOnce to retry item")
	}
	stats := disp.Stats()
	if stats.DeliveredTotal != 1 || stats.Pending != 0 || stats.DeliveredStored != 0 {
		t.Fatalf("expected 1 delivered and 0 rows left on disk, got %+v", stats)
	}
}

func TestPassthroughModeZeroDisk(t *testing.T) {
	var hits atomic.Int32
	doneCh := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
		select {
		case doneCh <- struct{}{}:
		default:
		}
	}))
	defer srv.Close()

	disp := NewDispatcher(nil, webhook.NewClient("test"), config.DeliveryConfig{
		Mode: config.DeliveryModePassthrough,
	}, func(string) config.WebhookConfig {
		return config.WebhookConfig{URL: srv.URL}
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	disp.Start(ctx)
	defer disp.Stop()

	evt := event.Event{
		ChannelType: event.ChannelTelegram,
		ChannelID:   "tg1",
		EventType:   event.EventMessageCreated,
		MessageID:   "100:1",
		OccurredAt:  "2026-12-31T12:00:00Z",
	}
	inserted, err := disp.Enqueue(ctx, evt)
	if err != nil || !inserted {
		t.Fatalf("passthrough enqueue failed: inserted=%v err=%v", inserted, err)
	}
	select {
	case <-doneCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for passthrough webhook delivery")
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 hit, got %d", hits.Load())
	}
}
