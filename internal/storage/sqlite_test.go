package storage

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"

	"github.com/fratuci-labs/mirrortap/internal/config"
)

func TestStoreCursorsSessionsAndChannels(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "mirrortap.sqlite")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	// Cursors
	if got, err := st.GetCursor("ch1", "imap:INBOX"); err != nil || got != "" {
		t.Fatalf("expected empty initial cursor, got %q err=%v", got, err)
	}
	if err := st.SetCursor("ch1", "imap:INBOX", "123:456"); err != nil {
		t.Fatalf("SetCursor: %v", err)
	}
	if got, err := st.GetCursor("ch1", "imap:INBOX"); err != nil || got != "123:456" {
		t.Fatalf("expected 123:456, got %q err=%v", got, err)
	}
	if err := st.DeleteCursor("ch1", "imap:INBOX"); err != nil {
		t.Fatalf("DeleteCursor: %v", err)
	}

	// MTProto sessions
	ctx := context.Background()
	if _, err := st.LoadMTProtoSession(ctx, "tg1"); err != ErrNotFound {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
	blob := []byte("mtproto-session-bytes")
	if err := st.StoreMTProtoSession(ctx, "tg1", blob); err != nil {
		t.Fatalf("StoreMTProtoSession: %v", err)
	}
	gotBlob, err := st.LoadMTProtoSession(ctx, "tg1")
	if err != nil || !bytes.Equal(gotBlob, blob) {
		t.Fatalf("unexpected session blob: %q err=%v", gotBlob, err)
	}

	// Channels & settings
	ch := config.ChannelConfig{
		ID:      "ch_wa",
		Driver:  config.DriverWhatsApp,
		Enabled: true,
	}
	if err := st.UpsertChannel(ch); err != nil {
		t.Fatalf("UpsertChannel: %v", err)
	}
	list, err := st.ListChannels()
	if err != nil || len(list) != 1 || list[0].ID != "ch_wa" {
		t.Fatalf("unexpected channels: %+v err=%v", list, err)
	}

	if err := st.SetSetting("webhook", config.WebhookConfig{URL: "https://hook.local"}); err != nil {
		t.Fatalf("SetSetting: %v", err)
	}
	var loaded config.WebhookConfig
	found, err := st.GetSetting("webhook", &loaded)
	if err != nil || !found || loaded.URL != "https://hook.local" {
		t.Fatalf("unexpected setting: found=%v val=%+v err=%v", found, loaded, err)
	}
}
