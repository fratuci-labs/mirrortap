package event

import (
	"fmt"
	"strings"
	"time"
)

// ChannelType identifies the messaging protocol source of an event.
type ChannelType string

const (
	ChannelWhatsApp ChannelType = "whatsapp"
	ChannelTelegram ChannelType = "telegram"
	ChannelDiscord  ChannelType = "discord"
	ChannelSlack    ChannelType = "slack"
	ChannelEmail    ChannelType = "email"
)

// EventType identifies the lifecycle event emitted to the webhook.
type EventType string

const (
	EventMessageCreated     EventType = "message.created"
	EventMessageEdited      EventType = "message.edited"
	EventMessageDeleted     EventType = "message.deleted"
	EventMessageTranscribed EventType = "message.transcribed"
)

// Direction indicates whether a message was received or sent by the monitored account.
type Direction string

const (
	DirectionInbound  Direction = "inbound"
	DirectionOutbound Direction = "outbound"
)

// TranscriptionStatus reports the state of audio transcription for an event.
const (
	TranscriptionPending   = "pending"
	TranscriptionCompleted = "completed"
	TranscriptionFailed    = "failed"
)

// Attachment describes lightweight metadata about an attached file or media item.
type Attachment struct {
	Kind            string `json:"kind"`
	MimeType        string `json:"mime_type"`
	FileName        string `json:"file_name,omitempty"`
	SizeBytes       int64  `json:"size_bytes,omitempty"`
	DurationSeconds int    `json:"duration_seconds,omitempty"`
	IsVoice         bool   `json:"is_voice,omitempty"`
}

// TranscriptionInfo carries metadata about asynchronous or synchronous audio transcription.
type TranscriptionInfo struct {
	Status          string `json:"status"`
	Language        string `json:"language,omitempty"`
	MimeType        string `json:"mime_type,omitempty"`
	DurationSeconds int    `json:"duration_seconds,omitempty"`
	Provider        string `json:"provider,omitempty"`
	Model           string `json:"model,omitempty"`
	Error           string `json:"error,omitempty"`
}

// Event is the unified JSON webhook contract emitted by mirrortap across all channels.
type Event struct {
	ChannelType     ChannelType        `json:"channel_type"`
	ChannelID       string             `json:"channel_id"`
	EventType       EventType          `json:"event_type"`
	MessageID       string             `json:"message_id"`
	TargetMessageID string             `json:"target_message_id"`
	ThreadID        string             `json:"thread_id"`
	IsGroup         bool               `json:"is_group"`
	Subject         string             `json:"subject"`
	Direction       Direction          `json:"direction"`
	SenderID        string             `json:"sender_id"`
	SenderName      string             `json:"sender_name"`
	BodyText        string             `json:"body_text"`
	Transcript      string             `json:"transcript,omitempty"`
	OccurredAt      string             `json:"occurred_at"`
	TranscribedAt   string             `json:"transcribed_at,omitempty"`
	IsVoice         bool               `json:"is_voice,omitempty"`
	AudioURL        string             `json:"audio_url,omitempty"`
	AudioBase64     string             `json:"audio_base64,omitempty"`
	AudioMime       string             `json:"audio_mime,omitempty"`
	Transcription   *TranscriptionInfo `json:"transcription,omitempty"`
	Attachments     []Attachment       `json:"attachments,omitempty"`
}

// AudioPayload carries transient audio bytes inside the process for in-RAM Base64 encoding,
// optional local relay, or transcription. It is never marshaled directly into webhook JSON.
type AudioPayload struct {
	Data            []byte
	MimeType        string
	FileName        string
	DurationSeconds int
	IsVoice         bool
}

// IncomingEvent wraps a normalized channel event with optional transient audio bytes.
type IncomingEvent struct {
	Event         Event
	Audio         *AudioPayload
	IsHistorySync bool
}

// IdempotencyKey returns the deterministic delivery key (<channel_id>:<message_id>:<event_type>).
func (e Event) IdempotencyKey() string {
	return fmt.Sprintf("%s:%s:%s",
		strings.TrimSpace(e.ChannelID),
		strings.TrimSpace(e.MessageID),
		strings.TrimSpace(string(e.EventType)),
	)
}

// HasAudio reports whether the event carries an audio attachment or audio MIME type.
func (e Event) HasAudio() bool {
	if strings.TrimSpace(e.AudioMime) != "" {
		return true
	}
	for _, att := range e.Attachments {
		if strings.EqualFold(att.Kind, "audio") || strings.HasPrefix(strings.ToLower(att.MimeType), "audio/") {
			return true
		}
	}
	return false
}

// FormatTimestamp normalizes a time.Time to RFC3339 UTC (using now if zero).
func FormatTimestamp(t time.Time) string {
	if t.IsZero() {
		t = time.Now().UTC()
	}
	return t.UTC().Format(time.RFC3339)
}

// Clone returns a deep copy of the Event slices and pointer fields.
func (e Event) Clone() Event {
	out := e
	if e.Transcription != nil {
		cp := *e.Transcription
		out.Transcription = &cp
	}
	if len(e.Attachments) > 0 {
		out.Attachments = make([]Attachment, len(e.Attachments))
		copy(out.Attachments, e.Attachments)
	}
	return out
}
