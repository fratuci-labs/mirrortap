package slack

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/coder/websocket"

	"github.com/fratuci-labs/mirrortap/internal/event"
)

type socketEnvelope struct {
	EnvelopeID string          `json:"envelope_id"`
	Type       string          `json:"type"` // hello | events_api | disconnect
	Payload    json.RawMessage `json:"payload"`
}

func (s *Source) runSocketModeSupervisor(ctx context.Context, stopCh <-chan struct{}) {
	backoff := 2 * time.Second
	for {
		select {
		case <-ctx.Done():
			return
		case <-stopCh:
			return
		default:
		}

		err := s.runSocketModeSession(ctx, stopCh)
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
			s.status.Note = "Reconnecting Slack Socket Mode..."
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

func (s *Source) openSocketURL(ctx context.Context) (string, error) {
	s.mu.RLock()
	cfg := s.cfg
	s.mu.RUnlock()

	if direct := strings.TrimSpace(cfg.Credentials.GatewayURL); direct != "" {
		return direct, nil
	}
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.Credentials.APIBaseURL), "/")
	if baseURL == "" {
		baseURL = "https://slack.com/api"
	}
	appTok := strings.TrimSpace(cfg.Credentials.AppToken)
	if appTok == "" {
		return "", errors.New("slack: app_token (xapp-...) required for Socket Mode")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/apps.connections.open", nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+appTok)
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 256*1024))
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("slack apps.connections.open http %d", resp.StatusCode)
	}
	var parsed struct {
		OK    bool   `json:"ok"`
		URL   string `json:"url"`
		Error string `json:"error"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return "", err
	}
	if !parsed.OK || strings.TrimSpace(parsed.URL) == "" {
		return "", fmt.Errorf("slack apps.connections.open error: %s", parsed.Error)
	}
	return strings.TrimSpace(parsed.URL), nil
}

func (s *Source) runSocketModeSession(ctx context.Context, stopCh <-chan struct{}) error {
	sessCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-stopCh:
			cancel()
		case <-sessCtx.Done():
		}
	}()

	wsURL, err := s.openSocketURL(sessCtx)
	if err != nil {
		return err
	}
	conn, _, err := websocket.Dial(sessCtx, wsURL, nil)
	if err != nil {
		return err
	}
	defer conn.Close(websocket.StatusNormalClosure, "shutdown")
	conn.SetReadLimit(8 << 20)

	for {
		_, data, err := conn.Read(sessCtx)
		if err != nil {
			return err
		}
		var env socketEnvelope
		if err := json.Unmarshal(data, &env); err != nil {
			continue
		}

		// Socket Mode transport-level ACK (required by Slack WS transport, performs zero channel mutation).
		if env.EnvelopeID != "" {
			ack, _ := json.Marshal(map[string]string{"envelope_id": env.EnvelopeID})
			_ = conn.Write(sessCtx, websocket.MessageText, ack)
		}

		switch env.Type {
		case "hello":
			s.mu.Lock()
			s.status.Status = "connected"
			s.status.LastError = ""
			s.status.Note = "Connected via Slack Socket Mode (Read-Only)."
			s.status.UpdatedAt = event.FormatTimestamp(time.Now().UTC())
			s.mu.Unlock()
		case "disconnect":
			return nil
		case "events_api":
			var cb slackEventCallback
			if json.Unmarshal(env.Payload, &cb) == nil && cb.Type == "event_callback" {
				_, _ = s.ingestCallback(sessCtx, cb)
			}
		}
	}
}
