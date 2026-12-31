package slack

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

func TestSlackSocketModeAndAudioDownload(t *testing.T) {
	var acksMu sync.Mutex
	var ackedIDs []string
	ackCh := make(chan struct{}, 2)

	var apiSrv *httptest.Server
	wsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close(websocket.StatusNormalClosure, "done")
		ctx := r.Context()

		_ = conn.Write(ctx, websocket.MessageText, []byte(`{"type":"hello"}`))
		// Message created with native Slack voice clip (subtype="slack_audio")
		_ = conn.Write(ctx, websocket.MessageText, []byte(`{
			"envelope_id":"env_1",
			"type":"events_api",
			"payload":{
				"type":"event_callback",
				"event":{
					"type":"message","channel":"C123","channel_type":"channel","user":"U1","text":"audio clip","ts":"1767182400.000100",
					"files":[{"id":"F1","name":"audio_message.webm","subtype":"slack_audio","mimetype":"audio/webm","size":9,"duration_ms":4000,"url_private_download":"`+apiSrv.URL+`/files/voice.webm"}]
				}
			}
		}`))
		_, rawAck1, _ := conn.Read(ctx)
		var ack1 map[string]string
		_ = json.Unmarshal(rawAck1, &ack1)
		acksMu.Lock()
		ackedIDs = append(ackedIDs, ack1["envelope_id"])
		acksMu.Unlock()
		ackCh <- struct{}{}

		// Message edited
		_ = conn.Write(ctx, websocket.MessageText, []byte(`{
			"envelope_id":"env_2",
			"type":"events_api",
			"payload":{
				"type":"event_callback",
				"event":{
					"type":"message","subtype":"message_changed","channel":"C123","channel_type":"channel","ts":"1767182405.000200",
					"message":{"user":"U1","text":"audio clip edited","ts":"1767182400.000100"}
				}
			}
		}`))
		_, rawAck2, _ := conn.Read(ctx)
		var ack2 map[string]string
		_ = json.Unmarshal(rawAck2, &ack2)
		acksMu.Lock()
		ackedIDs = append(ackedIDs, ack2["envelope_id"])
		acksMu.Unlock()
		ackCh <- struct{}{}

		<-ctx.Done()
	}))
	defer wsSrv.Close()

	wsURL := "ws" + strings.TrimPrefix(wsSrv.URL, "http")
	apiSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/apps.connections.open":
			if r.Header.Get("Authorization") != "Bearer xapp-test" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(`{"ok":true,"url":"` + wsURL + `"}`))
		case "/files/voice.webm":
			if r.Header.Get("Authorization") != "Bearer xoxb-test" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte("WEBM-VOX!"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer apiSrv.Close()

	st, err := storage.Open(filepath.Join(t.TempDir(), "sl.sqlite"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer st.Close()

	src, err := New(config.ChannelConfig{
		ID:      "ch_slack",
		Driver:  config.DriverSlack,
		Enabled: true,
		Credentials: config.ChannelCredentials{
			AppToken:   "xapp-test",
			BotToken:   "xoxb-test",
			APIBaseURL: apiSrv.URL,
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
	doneCh := make(chan struct{}, 2)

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

	for i := 0; i < 2; i++ {
		select {
		case <-doneCh:
		case <-time.After(3 * time.Second):
			t.Fatalf("timeout waiting for slack event #%d", i+1)
		}
	}
	for i := 0; i < 2; i++ {
		select {
		case <-ackCh:
		case <-time.After(3 * time.Second):
			t.Fatalf("timeout waiting for slack ack #%d", i+1)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if got[0].Event.EventType != event.EventMessageCreated || !got[0].Event.IsVoice || got[0].Audio == nil || !got[0].Audio.IsVoice || string(got[0].Audio.Data) != "WEBM-VOX!" {
		t.Fatalf("expected create + downloaded native slack voice clip, got %+v", got[0])
	}
	if got[1].Event.EventType != event.EventMessageEdited || got[1].Event.TargetMessageID != "C123:1767182400.000100" {
		t.Fatalf("expected edited event targeting original ts, got %+v", got[1])
	}
	acksMu.Lock()
	if len(ackedIDs) != 2 || ackedIDs[0] != "env_1" || ackedIDs[1] != "env_2" {
		t.Fatalf("expected Socket Mode envelope ACKs, got %v", ackedIDs)
	}
	acksMu.Unlock()
}

func TestSlackRESTPollingWithCursor(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer xoxb-rest" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{
			"ok": true,
			"messages": [
				{"user":"U2","text":"newer","ts":"1767182420.000200"},
				{"user":"U1","text":"older","ts":"1767182410.000100"}
			]
		}`))
	}))
	defer srv.Close()

	st, err := storage.Open(filepath.Join(t.TempDir(), "sl_rest.sqlite"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer st.Close()

	src, err := New(config.ChannelConfig{
		ID:      "ch_sl_rest",
		Driver:  config.DriverSlack,
		Enabled: true,
		Filters: event.FilterConfig{AllowChats: []string{"sl:C999"}},
		Credentials: config.ChannelCredentials{
			BotToken:   "xoxb-rest",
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
	if got[0].BodyText != "older" || got[1].BodyText != "newer" {
		t.Fatalf("expected chronological order, got %q then %q", got[0].BodyText, got[1].BodyText)
	}
	if cur, _ := st.GetCursor("ch_sl_rest", "slack:channel:C999"); cur != "1767182420.000200" {
		t.Fatalf("expected persisted cursor, got %q", cur)
	}
}
