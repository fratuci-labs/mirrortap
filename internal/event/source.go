package event

import "context"

// EventSink receives passively captured events from a channel connector.
type EventSink func(ctx context.Context, inc IncomingEvent) error

// PairingRequest carries optional user input for interactive QR/code/phone/2FA pairing.
type PairingRequest struct {
	Phone       string `json:"phone,omitempty"`
	AuthCode    string `json:"auth_code,omitempty"`
	Password2FA string `json:"password_2fa,omitempty"`
}

// GroupRef represents a discovered group or channel selectable in per-channel filters.
type GroupRef struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// SourceStatus summarizes live connection and pairing state for a read-only channel connector.
type SourceStatus struct {
	ChannelID      string      `json:"channel_id"`
	Label          string      `json:"label,omitempty"`
	Driver         string      `json:"driver"`
	ChannelType    ChannelType `json:"channel_type"`
	Enabled        bool        `json:"enabled"`
	Status         string      `json:"status"` // connected | pairing | awaiting_code | awaiting_2fa | paused | disconnected | error
	Identity       string      `json:"identity,omitempty"`
	QRPayload      string      `json:"qr_payload,omitempty"`
	PairCode8      string      `json:"pair_code_8,omitempty"`
	ExpiresAt      string      `json:"expires_at,omitempty"`
	Note           string      `json:"note,omitempty"`
	LastError      string      `json:"last_error,omitempty"`
	EventsCaptured int64       `json:"events_captured"`
	EventsDropped  int64       `json:"events_dropped"`
	UpdatedAt      string      `json:"updated_at,omitempty"`
}
