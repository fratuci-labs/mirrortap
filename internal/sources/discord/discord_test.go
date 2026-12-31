package discord

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/event"
	"github.com/fratuci-labs/mirrortap/internal/storage"
)

func TestDiscordGatewayAndAudioRelay(t *testing.T) {
	audioSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("DISCORD-OGG"))
	}))
	defer audioSrv.Close()

	gwSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close(websocket.StatusNormalClosure, "done")
		ctx := r.Context()

		// 1. Send HELLO
		_ = conn.Write(ctx, websocket.MessageText, []byte(`{"op":10,"d":{"heartbeat_interval":5000}}`))
		// 2. Read IDENTIFY
		_, rawID, err := conn.Read(ctx)
		if err != nil {
			return
		}
		var idFrame map[string]any
		_ = json.Unmarshal(rawID, &idFrame)
		if int(idFrame["op"].(float64)) != 2 {
			return
		}
		// 3. Send READY
		_ = conn.Write(ctx, websocket.MessageText, []byte(`{"op":0,"s":1,"t":"READY","d":{"session_id":"sess_xyz","user":{"id":"999","username":"tapbot"}}}`))
		// 4. Send MESSAGE_CREATE with native voice message (flags=8192)
		_ = conn.Write(ctx, websocket.MessageText, []byte(`{"op":0,"s":2,"t":"MESSAGE_CREATE","d":{"id":"m10","channel_id":"c50","guild_id":"g1","content":"oi","flags":8192,"timestamp":"2026-12-31T12:00:00Z","author":{"id":"123","username":"alice"},"attachments":[{"id":"a1","filename":"voice-message.ogg","content_type":"audio/ogg","size":11,"url":"`+audioSrv.URL+`","duration_secs":5,"waveform":"AAECAw=="}]}}`))
		// 4b. Send MESSAGE_CREATE with plain MP3 file (no voice flag/waveform) -> must NOT download binary
		_ = conn.Write(ctx, websocket.MessageText, []byte(`{"op":0,"s":3,"t":"MESSAGE_CREATE","d":{"id":"m11","channel_id":"c50","guild_id":"g1","content":"song","timestamp":"2026-12-31T12:00:30Z","author":{"id":"123","username":"alice"},"attachments":[{"id":"a2","filename":"song.mp3","content_type":"audio/mpeg","size":11,"url":"`+audioSrv.URL+`"}]}}`))
		// 5. Send MESSAGE_UPDATE
		_ = conn.Write(ctx, websocket.MessageText, []byte(`{"op":0,"s":4,"t":"MESSAGE_UPDATE","d":{"id":"m10","channel_id":"c50","guild_id":"g1","content":"oi editado","edited_timestamp":"2026-12-31T12:01:00Z","author":{"id":"123","username":"alice"}}}`))
		// 6. Send MESSAGE_DELETE
		_ = conn.Write(ctx, websocket.MessageText, []byte(`{"op":0,"s":5,"t":"MESSAGE_DELETE","d":{"id":"m10","channel_id":"c50","guild_id":"g1"}}`))

		<-ctx.Done()
	}))
	defer gwSrv.Close()

	st, err := storage.Open(filepath.Join(t.TempDir(), "dc.sqlite"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer st.Close()

	wsURL := "ws" + strings.TrimPrefix(gwSrv.URL, "http")
	src, err := New(config.ChannelConfig{
		ID:      "ch_dc",
		Driver:  config.DriverDiscord,
		Enabled: true,
		Credentials: config.ChannelCredentials{
			BotToken:   "bot-tok",
			GatewayURL: wsURL,
		},
	}, Options{
		Cursors:   st,
		NeedAudio: func() bool { return true },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	var mu sync.Mutex
	var got []event.IncomingEvent
	doneCh := make(chan struct{}, 4)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := src.Start(ctx, func(_ context.Context, inc event.IncomingEvent) error {
		mu.Lock()
		got = append(got, inc)
		mu.Unlock()
		doneCh <- struct{}{}
		return nil
	}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer src.Stop(context.Background())

	for i := 0; i < 4; i++ {
		select {
		case <-doneCh:
		case <-time.After(3 * time.Second):
			t.Fatalf("timeout waiting for gateway event #%d", i+1)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if got[0].Event.EventType != event.EventMessageCreated || !got[0].Event.IsVoice || got[0].Audio == nil || !got[0].Audio.IsVoice || string(got[0].Audio.Data) != "DISCORD-OGG" {
		t.Fatalf("unexpected create+voice audio event: %+v", got[0])
	}
	if got[1].Event.IsVoice || got[1].Audio != nil || len(got[1].Event.Attachments) != 1 {
		t.Fatalf("expected plain song.mp3 NOT downloaded in VoiceOnly mode, got %+v", got[1])
	}
	if got[2].Event.EventType != event.EventMessageEdited || got[2].Event.TargetMessageID != "c50:m10" {
		t.Fatalf("unexpected edit event: %+v", got[2])
	}
	if got[3].Event.EventType != event.EventMessageDeleted || got[3].Event.TargetMessageID != "c50:m10" {
		t.Fatalf("unexpected delete event: %+v", got[3])
	}
	if cur, _ := st.GetCursor("ch_dc", "discord:gw_seq"); cur != "5" {
		t.Fatalf("expected persisted gw_seq=5, got %q", cur)
	}
	if sid, _ := st.GetCursor("ch_dc", "discord:gw_session_id"); sid != "sess_xyz" {
		t.Fatalf("expected persisted session_id=sess_xyz, got %q", sid)
	}
}

func TestDiscordRESTPollingWithSnowflakeCursor(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bot rest-tok" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`[
			{"id":"200","channel_id":"c1","content":"second","timestamp":"2026-12-31T12:02:00Z","author":{"id":"u1","username":"bob"}},
			{"id":"100","channel_id":"c1","content":"first","timestamp":"2026-12-31T12:01:00Z","author":{"id":"u1","username":"bob"}}
		]`))
	}))
	defer srv.Close()

	st, err := storage.Open(filepath.Join(t.TempDir(), "dc_rest.sqlite"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer st.Close()

	src, err := New(config.ChannelConfig{
		ID:      "ch_dc_rest",
		Driver:  config.DriverDiscord,
		Enabled: true,
		Filters: event.FilterConfig{AllowChats: []string{"dc:c1"}},
		Credentials: config.ChannelCredentials{
			BotToken:   "rest-tok",
			APIBaseURL: srv.URL,
			UseGateway: event.BoolPtr(false),
		},
	}, Options{Cursors: st})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var got []event.Event
	src.emit = func(_ context.Context, inc event.IncomingEvent) error {
		got = append(got, inc.Event)
		return nil
	}
	acc, _, err := src.PollOnce(context.Background())
	if err != nil || acc != 2 || len(got) != 2 {
		t.Fatalf("expected 2 polled messages, got acc=%d len=%d err=%v", acc, len(got), err)
	}
	if got[0].BodyText != "first" || got[1].BodyText != "second" {
		t.Fatalf("expected chronological order, got %q then %q", got[0].BodyText, got[1].BodyText)
	}
	if cur, _ := st.GetCursor("ch_dc_rest", "discord:channel:c1"); cur != "200" {
		t.Fatalf("expected cursor 200, got %q", cur)
	}
}
