package event

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestEventJSONContract(t *testing.T) {
	evt := Event{
		ChannelType: ChannelWhatsApp,
		ChannelID:   "ch_main",
		EventType:   EventMessageCreated,
		MessageID:   "3EB0123",
		ThreadID:    "5511999990000@s.whatsapp.net",
		IsGroup:     false,
		Direction:   DirectionInbound,
		SenderID:    "5511999990000",
		SenderName:  "Alice",
		BodyText:    "Hello",
		OccurredAt:  "2026-12-31T12:00:00Z",
	}

	raw, err := json.Marshal(evt)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	js := string(raw)

	// target_message_id and subject must always be present even when empty
	if !strings.Contains(js, `"target_message_id":""`) {
		t.Errorf("expected empty target_message_id in JSON: %s", js)
	}
	if !strings.Contains(js, `"subject":""`) {
		t.Errorf("expected empty subject in JSON: %s", js)
	}
	// audio_url and audio_mime must be omitted when absent
	if strings.Contains(js, `"audio_url"`) || strings.Contains(js, `"audio_mime"`) {
		t.Errorf("expected audio_url/audio_mime omitted when empty: %s", js)
	}
	if got := evt.IdempotencyKey(); got != "ch_main:3EB0123:message.created" {
		t.Errorf("unexpected IdempotencyKey: %q", got)
	}
}

func TestEvaluateFilterDefaults(t *testing.T) {
	f := DefaultFilterConfig(ChannelWhatsApp)

	if ok, reason := EvaluateFilter(ChannelWhatsApp, f, FilterCandidate{ThreadID: "status@broadcast"}); ok || reason != "status_broadcast_ignored" {
		t.Fatalf("expected status@broadcast dropped, got ok=%v reason=%s", ok, reason)
	}
	if ok, reason := EvaluateFilter(ChannelWhatsApp, f, FilterCandidate{ThreadID: "120363000@newsletter"}); ok || reason != "newsletter_ignored" {
		t.Fatalf("expected @newsletter dropped, got ok=%v reason=%s", ok, reason)
	}
	// Groups are allowed by default (ignore_groups=false)
	if ok, reason := EvaluateFilter(ChannelWhatsApp, f, FilterCandidate{ThreadID: "120363111@g.us", IsGroup: true}); !ok {
		t.Fatalf("expected group allowed by default, got reason=%s", reason)
	}
	// Disabling groups drops them
	f.IgnoreGroups = BoolPtr(true)
	if ok, reason := EvaluateFilter(ChannelWhatsApp, f, FilterCandidate{ThreadID: "120363111@g.us", IsGroup: true}); ok || reason != "groups_ignored" {
		t.Fatalf("expected group dropped when ignore_groups=true, got ok=%v reason=%s", ok, reason)
	}
}

func TestEvaluateFilterAllowAndBlockLists(t *testing.T) {
	f := FilterConfig{
		AllowChats: []string{"Suporte Técnico", "5511888880000"},
		BlockChats: []string{"5511777770000@s.whatsapp.net"},
	}

	if ok, _ := EvaluateFilter(ChannelWhatsApp, f, FilterCandidate{ThreadID: "120363999@g.us", IsGroup: true, ChatTitle: "suporte tecnico"}); !ok {
		t.Fatal("expected accent-folded title match in allowlist")
	}
	if ok, _ := EvaluateFilter(ChannelWhatsApp, f, FilterCandidate{ThreadID: "5511888880000@s.whatsapp.net"}); !ok {
		t.Fatal("expected normalized phone match in allowlist")
	}
	if ok, reason := EvaluateFilter(ChannelWhatsApp, f, FilterCandidate{ThreadID: "5511999990000@s.whatsapp.net"}); ok || reason != "chat_not_in_allowlist" {
		t.Fatalf("expected non-allowlisted chat dropped, got ok=%v reason=%s", ok, reason)
	}
	if ok, reason := EvaluateFilter(ChannelWhatsApp, f, FilterCandidate{ThreadID: "5511777770000@s.whatsapp.net"}); ok || reason != "chat_blocked" {
		t.Fatalf("expected blocklisted chat dropped, got ok=%v reason=%s", ok, reason)
	}
}

func TestEvaluateFilterEmail(t *testing.T) {
	f := DefaultFilterConfig(ChannelEmail)
	f.AllowSenders = []string{"@example.org"}
	f.SubjectKeywords = []string{"fatura"}

	if ok, reason := EvaluateFilter(ChannelEmail, f, FilterCandidate{
		ThreadID:      "customer@example.org",
		SenderAddress: "noreply@example.org",
		Subject:       "Fatura #10",
	}); ok || reason != "email_sender_blocked" {
		t.Fatalf("expected noreply blocked, got ok=%v reason=%s", ok, reason)
	}

	if ok, reason := EvaluateFilter(ChannelEmail, f, FilterCandidate{
		ThreadID:      "customer@example.org",
		SenderAddress: "alice@example.org",
		Subject:       "Sua Fátura mensal",
	}); !ok {
		t.Fatalf("expected matching email allowed, got reason=%s", reason)
	}

	if ok, reason := EvaluateFilter(ChannelEmail, f, FilterCandidate{
		ThreadID:      "customer@example.org",
		SenderAddress: "alice@example.org",
		Subject:       "Reunião semanal",
	}); ok || reason != "email_subject_mismatch" {
		t.Fatalf("expected subject mismatch dropped, got ok=%v reason=%s", ok, reason)
	}
}

func TestEvaluateFilterDirectAndSelectedGroupsMatrix(t *testing.T) {
	// 1. Direct ON + Only selected groups ["Suporte", "tg:-100999"]
	f := FilterConfig{
		CaptureDirect: BoolPtr(true),
		CaptureGroups: BoolPtr(true),
		AllowedGroups: []string{"Suporte", "tg:-100999"},
	}
	if ok, r := EvaluateFilter(ChannelTelegram, f, FilterCandidate{ThreadID: "tg:555", IsGroup: false}); !ok {
		t.Fatalf("expected direct 1:1 allowed independently of AllowedGroups, got %s", r)
	}
	if ok, r := EvaluateFilter(ChannelTelegram, f, FilterCandidate{ThreadID: "tg:-100111", IsGroup: true, ChatTitle: "Suporte"}); !ok {
		t.Fatalf("expected selected group by title allowed, got %s", r)
	}
	if ok, r := EvaluateFilter(ChannelTelegram, f, FilterCandidate{ThreadID: "tg:-100999", IsGroup: true, ChatTitle: "Ops"}); !ok {
		t.Fatalf("expected selected group by ID allowed, got %s", r)
	}
	if ok, r := EvaluateFilter(ChannelTelegram, f, FilterCandidate{ThreadID: "tg:-100222", IsGroup: true, ChatTitle: "Off-Topic"}); ok || r != "group_not_selected" {
		t.Fatalf("expected unselected group dropped, got ok=%v reason=%s", ok, r)
	}

	// 2. Direct OFF + Selected groups ON
	f.CaptureDirect = BoolPtr(false)
	if ok, r := EvaluateFilter(ChannelTelegram, f, FilterCandidate{ThreadID: "tg:555", IsGroup: false}); ok || r != "direct_chats_disabled" {
		t.Fatalf("expected direct chat dropped when capture_direct=false, got ok=%v reason=%s", ok, r)
	}
	if ok, r := EvaluateFilter(ChannelTelegram, f, FilterCandidate{ThreadID: "tg:-100999", IsGroup: true}); !ok {
		t.Fatalf("expected selected group still allowed when direct=false, got %s", r)
	}
}
