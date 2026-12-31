package discord

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	"github.com/fratuci-labs/mirrortap/internal/event"
)

const (
	// Read-only Gateway intents: GUILDS (1<<0) | GUILD_MESSAGES (1<<9) | DIRECT_MESSAGES (1<<12) | MESSAGE_CONTENT (1<<15)
	readOnlyGatewayIntents = (1 << 0) | (1 << 9) | (1 << 12) | (1 << 15)
	defaultGatewayURL      = "wss://gateway.discord.gg/?v=10&encoding=json"
)

type gatewayFrame struct {
	Op int             `json:"op"`
	D  json.RawMessage `json:"d,omitempty"`
	S  *int64          `json:"s,omitempty"`
	T  string          `json:"t,omitempty"`
}

func (s *Source) runGatewaySupervisor(ctx context.Context, stopCh <-chan struct{}) {
	backoff := 2 * time.Second
	for {
		select {
		case <-ctx.Done():
			return
		case <-stopCh:
			return
		default:
		}

		err := s.runGatewaySession(ctx, stopCh)
		if ctx.Err() != nil {
			return
		}
		select {
		case <-stopCh:
			return
		default:
		}

		s.mu.Lock()
		if err != nil {
			s.status.Status = "disconnected"
			s.status.LastError = err.Error()
			s.status.Note = "Reconnecting Discord Gateway..."
		}
		s.mu.Unlock()

		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-stopCh:
			timer.Stop()
			return
		case <-timer.C:
		}
		backoff *= 2
		if backoff > 30*time.Second {
			backoff = 30 * time.Second
		}
	}
}

func (s *Source) runGatewaySession(ctx context.Context, stopCh <-chan struct{}) error {
	s.mu.RLock()
	cfg := s.cfg
	s.mu.RUnlock()

	gwURL := strings.TrimSpace(cfg.Credentials.GatewayURL)
	if gwURL == "" {
		gwURL = defaultGatewayURL
	}
	token := strings.TrimSpace(cfg.Credentials.BotToken)

	sessCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-stopCh:
			cancel()
		case <-sessCtx.Done():
		}
	}()

	conn, _, err := websocket.Dial(sessCtx, gwURL, nil)
	if err != nil {
		return err
	}
	defer conn.Close(websocket.StatusNormalClosure, "shutdown")
	conn.SetReadLimit(8 << 20)

	// 1. Expect Op 10 HELLO with heartbeat_interval
	_, rawHello, err := conn.Read(sessCtx)
	if err != nil {
		return err
	}
	var hello gatewayFrame
	if err := json.Unmarshal(rawHello, &hello); err != nil || hello.Op != 10 {
		return fmt.Errorf("discord gateway: expected HELLO op 10, got op %d", hello.Op)
	}
	var helloData struct {
		HeartbeatInterval int `json:"heartbeat_interval"`
	}
	_ = json.Unmarshal(hello.D, &helloData)
	hbInterval := time.Duration(helloData.HeartbeatInterval) * time.Millisecond
	if hbInterval < 50*time.Millisecond {
		hbInterval = 41250 * time.Millisecond
	}

	var seq atomic.Int64
	sessionID := ""
	if s.cursors != nil {
		if rawSeq, _ := s.cursors.GetCursor(cfg.ID, "discord:gw_seq"); rawSeq != "" {
			if n, pErr := strconv.ParseInt(rawSeq, 10, 64); pErr == nil && n > 0 {
				seq.Store(n)
			}
		}
		sessionID, _ = s.cursors.GetCursor(cfg.ID, "discord:gw_session_id")
	}

	// 2. Send RESUME (op 6) if cursor session exists, else IDENTIFY (op 2).
	if sessionID != "" && seq.Load() > 0 {
		resumePayload, _ := json.Marshal(map[string]any{
			"op": 6,
			"d": map[string]any{
				"token":      token,
				"session_id": sessionID,
				"seq":        seq.Load(),
			},
		})
		if err := conn.Write(sessCtx, websocket.MessageText, resumePayload); err != nil {
			return err
		}
	} else {
		identifyPayload, _ := json.Marshal(map[string]any{
			"op": 2,
			"d": map[string]any{
				"token":   token,
				"intents": readOnlyGatewayIntents,
				"properties": map[string]string{
					"os":      "linux",
					"browser": "mirrortap",
					"device":  "mirrortap",
				},
			},
		})
		if err := conn.Write(sessCtx, websocket.MessageText, identifyPayload); err != nil {
			return err
		}
	}

	// 3. Start read-only heartbeat loop (op 1).
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		ticker := time.NewTicker(hbInterval)
		defer ticker.Stop()
		for {
			select {
			case <-sessCtx.Done():
				return
			case <-ticker.C:
				var d any
				if cur := seq.Load(); cur > 0 {
					d = cur
				}
				pkt, _ := json.Marshal(map[string]any{"op": 1, "d": d})
				if wErr := conn.Write(sessCtx, websocket.MessageText, pkt); wErr != nil {
					cancel()
					return
				}
			}
		}
	}()
	defer func() {
		cancel()
		<-hbDone
	}()

	// 4. Read dispatch frames passively.
	for {
		_, data, err := conn.Read(sessCtx)
		if err != nil {
			return err
		}
		var frame gatewayFrame
		if err := json.Unmarshal(data, &frame); err != nil {
			continue
		}
		if frame.S != nil && *frame.S > 0 {
			seq.Store(*frame.S)
			if s.cursors != nil {
				_ = s.cursors.SetCursor(cfg.ID, "discord:gw_seq", strconv.FormatInt(*frame.S, 10))
			}
		}
		switch frame.Op {
		case 0: // Dispatch
			switch frame.T {
			case "READY":
				var ready struct {
					SessionID string `json:"session_id"`
					User      struct {
						ID       string `json:"id"`
						Username string `json:"username"`
					} `json:"user"`
				}
				if json.Unmarshal(frame.D, &ready) == nil {
					s.mu.Lock()
					s.botUserID = ready.User.ID
					s.status.Status = "connected"
					s.status.Identity = ready.User.Username
					s.status.LastError = ""
					s.status.Note = "Connected via Discord Gateway v10 (Read-Only)."
					s.status.UpdatedAt = event.FormatTimestamp(time.Now().UTC())
					s.mu.Unlock()
					if s.cursors != nil && ready.SessionID != "" {
						_ = s.cursors.SetCursor(cfg.ID, "discord:gw_session_id", ready.SessionID)
					}
				}
			case "RESUMED":
				s.mu.Lock()
				s.status.Status = "connected"
				s.status.LastError = ""
				s.mu.Unlock()
			case "MESSAGE_CREATE", "MESSAGE_UPDATE", "MESSAGE_DELETE":
				var msg discordMessage
				if json.Unmarshal(frame.D, &msg) == nil && msg.ID != "" {
					_, _ = s.ingestMessage(sessCtx, frame.T, msg)
				}
			}
		case 7: // Reconnect requested by Discord
			return nil
		case 9: // Invalid session: clear stored session cursor so next dial sends IDENTIFY
			if s.cursors != nil {
				_ = s.cursors.DeleteCursor(cfg.ID, "discord:gw_session_id")
				_ = s.cursors.DeleteCursor(cfg.ID, "discord:gw_seq")
			}
			return nil
		}
	}
}
