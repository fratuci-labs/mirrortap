package telegram

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/gotd/td/tg"

	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/event"
	"github.com/fratuci-labs/mirrortap/internal/storage"
)

type fakeCatchUpAPI struct {
	pages []tg.UpdatesDifferenceClass
	idx   int
}

func (f *fakeCatchUpAPI) UpdatesGetState(context.Context) (*tg.UpdatesState, error) {
	return &tg.UpdatesState{Pts: 120, Qts: 0, Date: 1767182400}, nil
}

func (f *fakeCatchUpAPI) UpdatesGetDifference(_ context.Context, _ *tg.UpdatesGetDifferenceRequest) (tg.UpdatesDifferenceClass, error) {
	if f.idx >= len(f.pages) {
		return &tg.UpdatesDifferenceEmpty{Date: 1767182400}, nil
	}
	p := f.pages[f.idx]
	f.idx++
	return p, nil
}

func TestTelegramOfflineCatchUpPtsAndGroupDiscovery(t *testing.T) {
	st, err := storage.Open(filepath.Join(t.TempDir(), "tg.sqlite"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer st.Close()

	src, err := NewUserbot(config.ChannelConfig{
		ID:      "ch_tg",
		Driver:  config.DriverTelegram,
		Enabled: true,
		Filters: event.FilterConfig{
			CaptureDirect: event.BoolPtr(true),
			CaptureGroups: event.BoolPtr(true),
			AllowedGroups: []string{"Suporte"},
		},
	}, UserbotOptions{Store: st})
	if err != nil {
		t.Fatalf("NewUserbot: %v", err)
	}

	var emitted []event.Event
	src.ownUserID = 100
	src.emit = func(_ context.Context, inc event.IncomingEvent) error {
		emitted = append(emitted, inc.Event)
		return nil
	}

	fakeAPI := &fakeCatchUpAPI{
		pages: []tg.UpdatesDifferenceClass{
			&tg.UpdatesDifferenceSlice{
				Users: []tg.UserClass{
					&tg.User{ID: 555, FirstName: "Bob", Username: "bob_user"},
				},
				Chats: []tg.ChatClass{
					&tg.Chat{ID: 200, Title: "Suporte"},
					&tg.Chat{ID: 300, Title: "Off-Topic"},
				},
				NewMessages: []tg.MessageClass{
					&tg.Message{
						ID:      10,
						PeerID:  &tg.PeerUser{UserID: 555},
						FromID:  &tg.PeerUser{UserID: 555},
						Date:    1767182400,
						Message: "Direct message 1",
					},
					&tg.Message{
						ID:      11,
						PeerID:  &tg.PeerChat{ChatID: 200},
						FromID:  &tg.PeerUser{UserID: 555},
						Date:    1767182402,
						Message: "Selected group message",
					},
					&tg.Message{
						ID:      12,
						PeerID:  &tg.PeerChat{ChatID: 300},
						FromID:  &tg.PeerUser{UserID: 555},
						Date:    1767182403,
						Message: "Unselected group message should drop",
					},
				},
				IntermediateState: tg.UpdatesState{Pts: 110, Qts: 0, Date: 1767182410},
			},
			&tg.UpdatesDifference{
				OtherUpdates: []tg.UpdateClass{
					&tg.UpdateEditMessage{
						Message: &tg.Message{
							ID:       10,
							PeerID:   &tg.PeerUser{UserID: 555},
							FromID:   &tg.PeerUser{UserID: 555},
							Date:     1767182400,
							EditDate: 1767182420,
							Message:  "Direct message 1 (edited)",
						},
						Pts: 112,
					},
					&tg.UpdateDeleteMessages{
						Messages: []int{10},
						Pts:      115,
					},
				},
				State: tg.UpdatesState{Pts: 115, Qts: 0, Date: 1767182430},
			},
		},
	}

	_, fallback := src.CatchUpOfflineUpdates(context.Background(), fakeAPI, 100, 0, 1767182300, time.Time{})
	if fallback {
		t.Fatal("unexpected fallback")
	}
	// Expected 4 emitted events: direct create, selected group create, direct edit, direct delete (Off-Topic group dropped!)
	if len(emitted) != 4 {
		t.Fatalf("expected 4 emitted events, got %d: %+v", len(emitted), emitted)
	}
	if emitted[0].BodyText != "Direct message 1" || emitted[0].IsGroup {
		t.Fatalf("unexpected direct event: %+v", emitted[0])
	}
	if emitted[1].BodyText != "Selected group message" || !emitted[1].IsGroup || emitted[1].Subject != "Suporte" {
		t.Fatalf("unexpected group event: %+v", emitted[1])
	}
	if emitted[2].EventType != event.EventMessageEdited || emitted[2].TargetMessageID != "555:10" {
		t.Fatalf("unexpected edit event: %+v", emitted[2])
	}
	if emitted[3].EventType != event.EventMessageDeleted || emitted[3].TargetMessageID != "555:10" {
		t.Fatalf("unexpected delete event: %+v", emitted[3])
	}

	// Verify DiscoverGroups returns both discovered groups from cache/SQLite.
	groups, err := src.DiscoverGroups(context.Background())
	if err != nil || len(groups) != 2 {
		t.Fatalf("expected 2 discovered groups, got %+v err=%v", groups, err)
	}

	// Verify pts persisted into SQLite and reloads cleanly.
	src2, err := NewUserbot(config.ChannelConfig{
		ID:      "ch_tg",
		Driver:  config.DriverTelegram,
		Enabled: true,
	}, UserbotOptions{Store: st})
	if err != nil {
		t.Fatalf("NewUserbot reload: %v", err)
	}
	if pts, _, _ := src2.UpdatesCursorSnapshot(); pts != 115 {
		t.Fatalf("expected persisted pts=115, got %d", pts)
	}
}

func TestTelegramVoiceOnlySkipsMusicAndOversized(t *testing.T) {
	src, err := NewUserbot(config.ChannelConfig{
		ID:      "ch_tg_voice",
		Driver:  config.DriverTelegram,
		Enabled: true,
	}, UserbotOptions{
		NeedAudio:     func() bool { return true },
		VoiceOnly:     func() bool { return true },
		AudioMaxBytes: func() int64 { return 5 << 20 },
	})
	if err != nil {
		t.Fatalf("NewUserbot: %v", err)
	}

	dlCalls := 0
	src.mediaDownloader = func(_ context.Context, _ tg.InputFileLocationClass) ([]byte, error) {
		dlCalls++
		return []byte("TG-VOICE-OGG"), nil
	}

	var got []event.IncomingEvent
	src.emit = func(_ context.Context, inc event.IncomingEvent) error {
		got = append(got, inc)
		return nil
	}

	ent := tg.Entities{Users: map[int64]*tg.User{777: {ID: 777, FirstName: "Carol"}}}

	// 1. Native Telegram voice note (Voice=true, <= 5 MiB) -> downloads bytes
	src.handleMTProtoMessage(context.Background(), ent, &tg.Message{
		ID:     1,
		PeerID: &tg.PeerUser{UserID: 777},
		Date:   1767182400,
		Media: &tg.MessageMediaDocument{
			Voice: true,
			Document: &tg.Document{
				ID:       901,
				MimeType: "audio/ogg",
				Size:     12000,
				Attributes: []tg.DocumentAttributeClass{
					&tg.DocumentAttributeAudio{Voice: true, Duration: 6},
				},
			},
		},
	}, event.EventMessageCreated, false)

	// 2. Attached music MP3 (Voice=false) -> must NOT download binary!
	src.handleMTProtoMessage(context.Background(), ent, &tg.Message{
		ID:     2,
		PeerID: &tg.PeerUser{UserID: 777},
		Date:   1767182405,
		Media: &tg.MessageMediaDocument{
			Voice: false,
			Document: &tg.Document{
				ID:       902,
				MimeType: "audio/mpeg",
				Size:     200000,
				Attributes: []tg.DocumentAttributeClass{
					&tg.DocumentAttributeFilename{FileName: "music.mp3"},
					&tg.DocumentAttributeAudio{Voice: false, Duration: 180},
				},
			},
		},
	}, event.EventMessageCreated, false)

	// 3. Oversized voice note (> 5 MiB) -> must NOT download binary, keeps attachments[]!
	src.handleMTProtoMessage(context.Background(), ent, &tg.Message{
		ID:     3,
		PeerID: &tg.PeerUser{UserID: 777},
		Date:   1767182410,
		Media: &tg.MessageMediaDocument{
			Voice: true,
			Document: &tg.Document{
				ID:       903,
				MimeType: "audio/ogg",
				Size:     6 << 20,
				Attributes: []tg.DocumentAttributeClass{
					&tg.DocumentAttributeAudio{Voice: true, Duration: 2400},
				},
			},
		},
	}, event.EventMessageCreated, false)

	if len(got) != 3 {
		t.Fatalf("expected 3 events emitted, got %d", len(got))
	}
	if dlCalls != 1 {
		t.Fatalf("expected downloader called strictly once (only for valid voice note), got %d", dlCalls)
	}
	if !got[0].Event.IsVoice || got[0].Audio == nil || !got[0].Audio.IsVoice || string(got[0].Audio.Data) != "TG-VOICE-OGG" {
		t.Fatalf("expected event #1 with voice audio bytes, got %+v", got[0])
	}
	if got[1].Event.IsVoice || got[1].Audio != nil || len(got[1].Event.Attachments) != 1 {
		t.Fatalf("expected event #2 (music.mp3) without binary audio, got %+v", got[1])
	}
	if !got[2].Event.IsVoice || got[2].Audio != nil || len(got[2].Event.Attachments) != 1 {
		t.Fatalf("expected event #3 (>5 MiB voice) without binary audio but preserving attachments, got %+v", got[2])
	}
}
