package web

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/event"
	"github.com/fratuci-labs/mirrortap/internal/media"
	"github.com/fratuci-labs/mirrortap/internal/outbox"
	"github.com/fratuci-labs/mirrortap/internal/redact"
	"github.com/fratuci-labs/mirrortap/internal/sources"
	"github.com/fratuci-labs/mirrortap/internal/webhook"
)

//go:embed static/index.html
var staticFS embed.FS

// Server serves the optional local Mini-UI (127.0.0.1 by default), control API, and ephemeral /media/{id} relay.
type Server struct {
	version    string
	noUI       bool
	manager    *sources.Manager
	dispatcher *outbox.Dispatcher
	relay      *media.Relay
	whClient   *webhook.Client
	mux        *http.ServeMux
	httpSrv    *http.Server
}

// Options configures the local HTTP server.
type Options struct {
	Version    string
	ListenAddr string
	AllowRemote bool
	NoUI       bool
	Manager    *sources.Manager
	Dispatcher *outbox.Dispatcher
	Relay      *media.Relay
	WHClient   *webhook.Client
}

// NewServer validates loopback binding rules and wires all strictly read-only control routes.
func NewServer(opts Options) (*Server, error) {
	addr := strings.TrimSpace(opts.ListenAddr)
	if addr == "" {
		addr = "127.0.0.1:8787"
	}
	if !opts.AllowRemote && !config.IsLoopbackListen(addr) {
		return nil, fmt.Errorf("web: refusing to bind to non-loopback address %q without --allow-remote", addr)
	}
	whCli := opts.WHClient
	if whCli == nil {
		whCli = webhook.NewClient(opts.Version)
	}
	s := &Server{
		version:    opts.Version,
		noUI:       opts.NoUI,
		manager:    opts.Manager,
		dispatcher: opts.Dispatcher,
		relay:      opts.Relay,
		whClient:   whCli,
		mux:        http.NewServeMux(),
	}
	s.registerRoutes()
	s.httpSrv = &http.Server{
		Addr:              addr,
		Handler:           s.mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	return s, nil
}

// Handler exposes the internal http.Handler for httptest verification.
func (s *Server) Handler() http.Handler { return s.mux }

// ListenAndServe starts the local HTTP server.
func (s *Server) ListenAndServe() error {
	err := s.httpSrv.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Shutdown gracefully closes the HTTP server.
func (s *Server) Shutdown(ctx context.Context) error {
	if s.httpSrv == nil {
		return nil
	}
	return s.httpSrv.Shutdown(ctx)
}

func (s *Server) registerRoutes() {
	// Ephemeral authenticated audio relay endpoint (active whenever relay is enabled, even with --no-ui).
	s.mux.HandleFunc("/media/", func(w http.ResponseWriter, r *http.Request) {
		if s.relay == nil {
			http.Error(w, "audio relay disabled", http.StatusNotFound)
			return
		}
		s.relay.ServeHTTP(w, r)
	})

	s.mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "version": s.version})
	})

	if s.noUI {
		return
	}

	s.mux.HandleFunc("/", s.handleIndex)
	s.mux.HandleFunc("/api/status", s.handleStatus)
	s.mux.HandleFunc("/api/settings", s.handleSettings)
	s.mux.HandleFunc("/api/webhook/test", s.handleWebhookTest)
	s.mux.HandleFunc("/api/redact/test", s.handleRedactTest)
	s.mux.HandleFunc("/api/outbox", s.handleOutbox)
	s.mux.HandleFunc("/api/outbox/retry", s.handleOutboxRetry)
	s.mux.HandleFunc("/api/transcription/models", s.handleWhisperModels)
	s.mux.HandleFunc("/api/transcription/models/", s.handleWhisperModelAction)
	s.mux.HandleFunc("/api/channels", s.handleChannels)
	s.mux.HandleFunc("/api/channels/", s.handleChannelAction)
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	data, err := staticFS.ReadFile("static/index.html")
	if err != nil {
		http.Error(w, "ui asset missing", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(data)
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var outStats outbox.Stats
	if s.dispatcher != nil {
		outStats = s.dispatcher.Stats()
	}
	var statuses []sources.SourceStatus
	if s.manager != nil {
		statuses = s.manager.ListStatuses()
	}
	audioCount := 0
	if s.relay != nil {
		audioCount = s.relay.Count()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"version":            s.version,
		"read_only":          true,
		"disclaimer":         config.DisclaimerText,
		"registered_drivers": sources.RegisteredDrivers(),
		"audio_relay_items":  audioCount,
		"outbox":             outStats,
		"channels":           statuses,
	})
}

type settingsPayload struct {
	Webhook       *config.WebhookConfig       `json:"webhook,omitempty"`
	Delivery      *config.DeliveryConfig      `json:"delivery,omitempty"`
	Media         *config.MediaConfig         `json:"media,omitempty"`
	ZeroMedia     *config.ZeroMediaConfig     `json:"zero_media,omitempty"`
	Transcription *config.TranscriptionConfig `json:"transcription,omitempty"`
	Redaction     *config.RedactionConfig     `json:"redaction,omitempty"`
	BuiltInRules  []string                    `json:"built_in_redaction_rules,omitempty"`
}

func (s *Server) handleSettings(w http.ResponseWriter, r *http.Request) {
	if s.manager == nil {
		http.Error(w, "manager unavailable", http.StatusServiceUnavailable)
		return
	}
	switch r.Method {
	case http.MethodGet:
		cfg := s.manager.ConfigSnapshot()
		wh := cfg.Webhook
		if wh.Secret != "" {
			wh.Secret = config.MaskSecret(wh.Secret)
		}
		tr := cfg.Transcription
		if tr.APIKey != "" {
			tr.APIKey = config.MaskSecret(tr.APIKey)
		}
		med := cfg.Media
		if med.Token != "" {
			med.Token = config.MaskSecret(med.Token)
		}
		writeJSON(w, http.StatusOK, settingsPayload{
			Webhook:       &wh,
			Delivery:      &cfg.Delivery,
			Media:         &med,
			ZeroMedia:     &cfg.ZeroMedia,
			Transcription: &tr,
			Redaction:     &cfg.Redaction,
			BuiltInRules:  redact.RuleNames,
		})

	case http.MethodPut, http.MethodPost:
		var req settingsPayload
		if err := readJSON(r, &req); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		if err := s.manager.UpdateGlobalSettings(req.Webhook, req.ZeroMedia, req.Transcription, req.Redaction, req.Delivery, req.Media); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})

	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleWebhookTest(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		ChannelID      string `json:"channel_id,omitempty"`
		URL            string `json:"url,omitempty"`
		Secret         string `json:"secret,omitempty"`
		SendBearerAuth *bool  `json:"send_bearer_auth,omitempty"`
	}
	_ = readJSON(r, &req)

	var target config.WebhookConfig
	if s.manager != nil {
		target = s.manager.ResolveWebhook(req.ChannelID)
	}
	if strings.TrimSpace(req.URL) != "" {
		target.URL = strings.TrimSpace(req.URL)
	}
	if strings.TrimSpace(req.Secret) != "" && !strings.Contains(req.Secret, "••••") {
		target.Secret = strings.TrimSpace(req.Secret)
	}
	if req.SendBearerAuth != nil {
		target.SendBearerAuth = req.SendBearerAuth
	}

	chID := strings.TrimSpace(req.ChannelID)
	if chID == "" {
		chID = "ch_test"
	}
	sample := event.Event{
		ChannelType: event.ChannelWhatsApp,
		ChannelID:   chID,
		EventType:   event.EventMessageCreated,
		MessageID:   fmt.Sprintf("test_%d", time.Now().UnixMilli()),
		ThreadID:    "0000000000@s.whatsapp.net",
		IsGroup:     false,
		Subject:     "",
		Direction:   event.DirectionInbound,
		SenderID:    "0000000000",
		SenderName:  "MirrorTap Test",
		BodyText:    "Synthetic read-only webhook connectivity test from mirrortap.",
		OccurredAt:  event.FormatTimestamp(time.Now().UTC()),
	}
	payload, _ := json.Marshal(sample)
	res := s.whClient.Post(r.Context(), target, sample.IdempotencyKey(), payload)
	out := map[string]any{
		"ok":          res.Err == nil,
		"status_code": res.StatusCode,
		"latency_ms":  res.Latency.Milliseconds(),
		"body_sample": res.BodySample,
	}
	if res.Err != nil {
		out["error"] = res.Err.Error()
		writeJSON(w, http.StatusBadGateway, out)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleRedactTest(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		Text   string                  `json:"text"`
		Config *config.RedactionConfig `json:"config,omitempty"`
	}
	if err := readJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	var redCfg config.RedactionConfig
	if req.Config != nil {
		redCfg = *req.Config
	} else if s.manager != nil {
		redCfg = s.manager.ConfigSnapshot().Redaction
	} else {
		redCfg = config.DefaultConfig().Redaction
	}
	red, err := redact.New(redCfg)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	res := red.RedactText(req.Text)
	writeJSON(w, http.StatusOK, map[string]any{
		"redacted":      res.Redacted,
		"output":        res.Text,
		"matched_rules": res.MatchedRules,
	})
}

func (s *Server) handleOutbox(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if s.dispatcher == nil {
		writeJSON(w, http.StatusOK, map[string]any{"stats": outbox.Stats{}, "rows": []outbox.Row{}})
		return
	}
	rows, _ := s.dispatcher.ListRows(50)
	writeJSON(w, http.StatusOK, map[string]any{
		"stats": s.dispatcher.Stats(),
		"rows":  rows,
	})
}

func (s *Server) handleOutboxRetry(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if s.dispatcher == nil {
		writeJSON(w, http.StatusOK, map[string]any{"retried": 0})
		return
	}
	n, err := s.dispatcher.RetryDead(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"retried": n})
}

func (s *Server) handleWhisperModels(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if s.manager == nil || s.manager.WhisperModels() == nil {
		writeError(w, http.StatusServiceUnavailable, "whisper model manager unavailable")
		return
	}
	writeJSON(w, http.StatusOK, s.manager.WhisperModels().Status())
}

func (s *Server) handleWhisperModelAction(w http.ResponseWriter, r *http.Request) {
	if s.manager == nil || s.manager.WhisperModels() == nil {
		writeError(w, http.StatusServiceUnavailable, "whisper model manager unavailable")
		return
	}
	mgr := s.manager.WhisperModels()
	trimmed := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/transcription/models/"), "/")
	if trimmed == "" {
		http.NotFound(w, r)
		return
	}
	switch trimmed {
	case "download":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			ModelID string `json:"model_id"`
		}
		if err := readJSON(r, &req); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		if err := mgr.StartDownload(req.ModelID); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusAccepted, mgr.Status())

	case "select":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			ModelID string `json:"model_id"`
		}
		if err := readJSON(r, &req); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		if err := mgr.SelectModel(req.ModelID); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, mgr.Status())

	default:
		if r.Method != http.MethodDelete {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if err := mgr.DeleteModel(trimmed); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, mgr.Status())
	}
}

func (s *Server) handleChannels(w http.ResponseWriter, r *http.Request) {
	if s.manager == nil {
		http.Error(w, "manager unavailable", http.StatusServiceUnavailable)
		return
	}
	switch r.Method {
	case http.MethodGet:
		cfg := s.manager.ConfigSnapshot()
		statuses := make(map[string]sources.SourceStatus)
		for _, st := range s.manager.ListStatuses() {
			statuses[st.ChannelID] = st
		}
		type item struct {
			Config config.ChannelConfig `json:"config"`
			Status sources.SourceStatus `json:"status"`
		}
		out := make([]item, 0, len(cfg.Channels))
		for _, ch := range cfg.Channels {
			out = append(out, item{
				Config: ch.Redacted(),
				Status: statuses[ch.ID],
			})
		}
		writeJSON(w, http.StatusOK, map[string]any{"channels": out})

	case http.MethodPost:
		var ch config.ChannelConfig
		if err := readJSON(r, &ch); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		saved, err := s.manager.UpsertChannel(ch)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		st, _ := s.manager.GetChannelStatus(saved.ID)
		writeJSON(w, http.StatusCreated, map[string]any{"config": saved.Redacted(), "status": st})

	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleChannelAction(w http.ResponseWriter, r *http.Request) {
	if s.manager == nil {
		http.Error(w, "manager unavailable", http.StatusServiceUnavailable)
		return
	}
	trimmed := strings.TrimPrefix(r.URL.Path, "/api/channels/")
	parts := strings.Split(strings.Trim(trimmed, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		http.NotFound(w, r)
		return
	}
	chID := parts[0]
	action := ""
	if len(parts) > 1 {
		action = parts[1]
	}

	if action == "" {
		switch r.Method {
		case http.MethodPut:
			var ch config.ChannelConfig
			if err := readJSON(r, &ch); err != nil {
				writeError(w, http.StatusBadRequest, err.Error())
				return
			}
			ch.ID = chID
			saved, err := s.manager.UpsertChannel(ch)
			if err != nil {
				writeError(w, http.StatusBadRequest, err.Error())
				return
			}
			st, _ := s.manager.GetChannelStatus(saved.ID)
			writeJSON(w, http.StatusOK, map[string]any{"config": saved.Redacted(), "status": st})
		case http.MethodDelete:
			if err := s.manager.DeleteChannel(r.Context(), chID); err != nil {
				writeError(w, http.StatusBadRequest, err.Error())
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"deleted": chID})
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
		return
	}

	switch action {
	case "qr.svg":
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		st, ok := s.manager.GetChannelStatus(chID)
		if !ok || strings.TrimSpace(st.QRPayload) == "" {
			http.NotFound(w, r)
			return
		}
		svg, err := RenderQRSVG(st.QRPayload)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		w.Header().Set("Content-Type", "image/svg+xml")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write([]byte(svg))

	case "pair":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req event.PairingRequest
		_ = readJSON(r, &req)
		st, err := s.manager.PairChannel(r.Context(), chID, req)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, st)

	case "pause":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		saved, err := s.manager.SetChannelEnabled(chID, false)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, saved.Redacted())

	case "resume":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		saved, err := s.manager.SetChannelEnabled(chID, true)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, saved.Redacted())

	case "revoke":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if err := s.manager.RevokeChannel(r.Context(), chID); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"revoked": chID})

	case "test":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		msg, err := s.manager.TestChannel(r.Context(), chID)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "message": msg})

	case "groups":
		if r.Method != http.MethodGet && r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		groups, err := s.manager.DiscoverChannelGroups(r.Context(), chID)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		var filters event.FilterConfig
		for _, ch := range s.manager.ConfigSnapshot().Channels {
			if ch.ID == chID {
				filters = ch.Filters
				break
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"groups":  groups,
			"filters": filters,
		})

	case "filters":
		if r.Method != http.MethodPut && r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var filters event.FilterConfig
		if err := readJSON(r, &filters); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		saved, err := s.manager.UpdateChannelFilters(chID, filters)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "filters": saved.Filters})

	default:
		http.NotFound(w, r)
	}
}

func readJSON(r *http.Request, dst any) error {
	raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return err
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return nil
	}
	return json.Unmarshal(raw, dst)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]any{"error": msg})
}
