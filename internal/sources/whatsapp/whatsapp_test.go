package whatsapp

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	waAdv "go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/event"
)

func TestTranslateMessageCreateEditDeleteAndAudio(t *testing.T) {
	chat := types.NewJID("5511999990000", types.DefaultUserServer)
	ts := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)

	// 1. Text message creation
	msgEvt := &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: chat, Sender: chat, IsFromMe: false},
			ID:            "3EB0CREATE",
			PushName:      "Alice",
			Timestamp:     ts,
		},
		Message: &waE2E.Message{Conversation: proto.String("Olá mundo")},
	}
	ev, ok := TranslateMessage("ch_main", msgEvt, "")
	if !ok {
		t.Fatal("expected create translated")
	}
	if ev.EventType != event.EventMessageCreated || ev.BodyText != "Olá mundo" || ev.Direction != event.DirectionInbound || ev.SenderID != "5511999990000" {
		t.Fatalf("unexpected create event: %+v", ev)
	}

	// 2. Edit via ProtocolMessage_MESSAGE_EDIT
	editEvt := &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: chat, Sender: chat, IsFromMe: true},
			ID:            "3EB0EDIT",
			Timestamp:     ts.Add(time.Minute),
		},
		Message: &waE2E.Message{
			ProtocolMessage: &waE2E.ProtocolMessage{
				Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
				Key:  &waCommon.MessageKey{ID: proto.String("3EB0CREATE")},
				EditedMessage: &waE2E.Message{
					Conversation: proto.String("Olá mundo (editado)"),
				},
			},
		},
	}
	evEdit, ok := TranslateMessage("ch_main", editEvt, "")
	if !ok || evEdit.EventType != event.EventMessageEdited || evEdit.TargetMessageID != "3EB0CREATE" || evEdit.Direction != event.DirectionOutbound {
		t.Fatalf("unexpected edit event: ok=%v ev=%+v", ok, evEdit)
	}

	// 3. Revoke via ProtocolMessage_REVOKE
	revEvt := &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: chat, Sender: chat},
			ID:            "3EB0DEL",
			Timestamp:     ts.Add(2 * time.Minute),
		},
		Message: &waE2E.Message{
			ProtocolMessage: &waE2E.ProtocolMessage{
				Type: waE2E.ProtocolMessage_REVOKE.Enum(),
				Key:  &waCommon.MessageKey{ID: proto.String("3EB0CREATE")},
			},
		},
	}
	evDel, ok := TranslateMessage("ch_main", revEvt, "")
	if !ok || evDel.EventType != event.EventMessageDeleted || evDel.TargetMessageID != "3EB0CREATE" {
		t.Fatalf("unexpected delete event: ok=%v ev=%+v", ok, evDel)
	}

	// 4. Audio voice note (PTT = true) vs non-voice music attachment (PTT = false) vs > 5 MiB PTT
	audEvt := &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: chat, Sender: chat},
			ID:            "3EB0AUD",
			Timestamp:     ts,
		},
		Message: &waE2E.Message{
			AudioMessage: &waE2E.AudioMessage{
				Mimetype:   proto.String("audio/ogg; codecs=opus"),
				FileLength: proto.Uint64(18432),
				Seconds:    proto.Uint32(12),
				PTT:        proto.Bool(true),
			},
		},
	}
	evAud, ok := TranslateMessage("ch_main", audEvt, "")
	if !ok || !evAud.HasAudio() || !evAud.IsVoice || len(evAud.Attachments) != 1 || !evAud.Attachments[0].IsVoice || evAud.Attachments[0].DurationSeconds != 12 {
		t.Fatalf("unexpected voice PTT event: ok=%v ev=%+v", ok, evAud)
	}

	musicEvt := &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: chat, Sender: chat},
			ID:            "3EB0MP3",
			Timestamp:     ts,
		},
		Message: &waE2E.Message{
			AudioMessage: &waE2E.AudioMessage{
				Mimetype:   proto.String("audio/mpeg"),
				FileLength: proto.Uint64(512000),
				Seconds:    proto.Uint32(180),
				PTT:        proto.Bool(false),
			},
		},
	}
	evMusic, ok := TranslateMessage("ch_main", musicEvt, "")
	if !ok || evMusic.IsVoice || len(evMusic.Attachments) != 1 || evMusic.Attachments[0].IsVoice {
		t.Fatalf("expected non-PTT music marked IsVoice=false, got %+v", evMusic)
	}

	// Verify maybeDownloadAudio downloads PTT <= 5 MiB, skips PTT == false, and skips PTT > 5 MiB.
	var dlCalls atomic.Int32
	src, err := New(config.ChannelConfig{ID: "ch_main", Driver: config.DriverWhatsApp, Enabled: true}, Options{
		NeedAudio:     func() bool { return true },
		VoiceOnly:     func() bool { return true },
		AudioMaxBytes: func() int64 { return 5 << 20 },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	src.mediaDownloader = func(context.Context, *waE2E.Message) ([]byte, error) {
		dlCalls.Add(1)
		return []byte("OPUS-VOICE-BYTES"), nil
	}

	gotVoice := src.maybeDownloadAudio(context.Background(), nil, audEvt.Message, evAud, false)
	if gotVoice == nil || !gotVoice.IsVoice || string(gotVoice.Data) != "OPUS-VOICE-BYTES" || dlCalls.Load() != 1 {
		t.Fatalf("expected PTT voice note downloaded, got %+v dlCalls=%d", gotVoice, dlCalls.Load())
	}

	gotMusic := src.maybeDownloadAudio(context.Background(), nil, musicEvt.Message, evMusic, false)
	if gotMusic != nil || dlCalls.Load() != 1 {
		t.Fatalf("expected non-PTT mp3 NOT downloaded, got %+v dlCalls=%d", gotMusic, dlCalls.Load())
	}

	bigEvt := &events.Message{
		Info: audEvt.Info,
		Message: &waE2E.Message{
			AudioMessage: &waE2E.AudioMessage{
				Mimetype:   proto.String("audio/ogg; codecs=opus"),
				FileLength: proto.Uint64(6 << 20), // 6 MiB > 5 MiB limit
				Seconds:    proto.Uint32(2500),
				PTT:        proto.Bool(true),
			},
		},
	}
	evBig, _ := TranslateMessage("ch_main", bigEvt, "")
	gotBig := src.maybeDownloadAudio(context.Background(), nil, bigEvt.Message, evBig, false)
	if gotBig != nil || dlCalls.Load() != 1 {
		t.Fatalf("expected >5 MiB PTT voice note NOT downloaded, got %+v dlCalls=%d", gotBig, dlCalls.Load())
	}
}

func TestReconnectSupervisorRetriesAndStopsOnLogout(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "wa_session.sqlite")
	src, err := New(config.ChannelConfig{
		ID:      "ch_wa",
		Driver:  config.DriverWhatsApp,
		Enabled: true,
	}, Options{SessionDBPath: dbPath})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Seed a synthetic paired device in SQLite.
	cli, err := src.ensureClient(context.Background())
	if err != nil {
		t.Fatalf("ensureClient: %v", err)
	}
	ownJID := types.NewJID("550000000100", types.DefaultUserServer)
	cli.Store.ID = &ownJID
	cli.Store.Account = &waAdv.ADVSignedDeviceIdentity{
		Details:             []byte{0x01},
		AccountSignature:    make([]byte, 64),
		AccountSignatureKey: make([]byte, 32),
		DeviceSignature:     make([]byte, 64),
	}
	if err := cli.Store.Save(context.Background()); err != nil {
		t.Fatalf("Store.Save: %v", err)
	}
	_ = src.Stop(context.Background())

	var attempts atomic.Int32
	var connected atomic.Bool
	connectedCh := make(chan struct{}, 1)

	src.connectRetryBase = 10 * time.Millisecond
	src.isConnectedFn = func(*whatsmeow.Client) bool { return connected.Load() }
	src.connectDialer = func(*whatsmeow.Client) error {
		if attempts.Add(1) < 3 {
			return errors.New("network not ready")
		}
		connected.Store(true)
		select {
		case connectedCh <- struct{}{}:
		default:
		}
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := src.Start(ctx, func(context.Context, event.IncomingEvent) error { return nil }); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer src.Stop(context.Background())

	select {
	case <-connectedCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting for reconnect; attempts=%d", attempts.Load())
	}

	// Simulate phone unlink -> loggedOut flag stops further reconnects.
	connected.Store(false)
	src.handleEvent(&events.LoggedOut{})
	time.Sleep(30 * time.Millisecond)
	if src.Status().Status != "disconnected" {
		t.Fatalf("expected disconnected after LoggedOut, got %+v", src.Status())
	}
}
