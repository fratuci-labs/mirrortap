package whatsapp

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
	_ "modernc.org/sqlite"

	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/event"
)

var setDevicePropsOnce sync.Once

func initReadOnlyDeviceProps() {
	setDevicePropsOnce.Do(func() {
		store.DeviceProps.Os = proto.String("MirrorTap (Read-Only)")
	})
}

// Options configures a passive WhatsApp multi-device connector.
type Options struct {
	SessionDBPath string
	NeedAudio     func() bool
	VoiceOnly     func() bool
	AudioMaxBytes func() int64
}

// Source implements a strictly read-only WhatsApp multi-device tap via whatsmeow (CGO_ENABLED=0).
// It NEVER sends messages, reactions, read receipts (MarkRead), presence updates, edits, or deletes.
type Source struct {
	mu            sync.RWMutex
	cfg           config.ChannelConfig
	sessionDBPath string
	needAudio     func() bool
	voiceOnly     func() bool
	audioMaxBytes func() int64
	emit          event.EventSink

	running       bool
	baseCtx       context.Context
	cancelSession context.CancelFunc
	status        event.SourceStatus

	waDB             *sql.DB
	waClient         *whatsmeow.Client
	supervisorCli    *whatsmeow.Client
	loggedOut        bool
	connectRetryBase time.Duration
	connectDialer    func(*whatsmeow.Client) error
	isConnectedFn    func(*whatsmeow.Client) bool
	mediaDownloader  func(ctx context.Context, msg *waE2E.Message) ([]byte, error)

	groupNames     map[string]string
	groupInfoTried map[string]bool
	phoneHint      string
}

// New creates a new passive WhatsApp connector.
func New(cfg config.ChannelConfig, opts Options) (*Source, error) {
	cfg.Driver = config.DriverWhatsApp
	if err := config.ValidateChannel(&cfg); err != nil {
		return nil, err
	}
	initReadOnlyDeviceProps()
	return &Source{
		cfg:            cfg,
		sessionDBPath:  strings.TrimSpace(opts.SessionDBPath),
		needAudio:      opts.NeedAudio,
		voiceOnly:      opts.VoiceOnly,
		audioMaxBytes:  opts.AudioMaxBytes,
		groupNames:     make(map[string]string),
		groupInfoTried: make(map[string]bool),
		status: event.SourceStatus{
			ChannelID:   cfg.ID,
			Label:       cfg.Label,
			Driver:      config.DriverWhatsApp,
			ChannelType: event.ChannelWhatsApp,
			Enabled:     cfg.Enabled,
			Status:      "disconnected",
		},
	}, nil
}

func (s *Source) ID() string     { return s.cfg.ID }
func (s *Source) Driver() string { return config.DriverWhatsApp }

// Start attaches the event sink and automatically reconnects an already-paired session in background.
func (s *Source) Start(ctx context.Context, emit event.EventSink) error {
	s.mu.Lock()
	s.emit = emit
	s.running = true
	if s.cancelSession != nil {
		s.cancelSession()
	}
	sessCtx, cancel := context.WithCancel(ctx)
	s.baseCtx = sessCtx
	s.cancelSession = cancel
	dbPath := s.sessionDBPath
	enabled := s.cfg.Enabled
	if !enabled {
		s.status.Status = "paused"
	}
	s.mu.Unlock()

	if enabled && dbPath != "" {
		if cli, err := s.ensureClient(sessCtx); err == nil && cli != nil && cli.Store != nil && cli.Store.ID != nil {
			s.mu.Lock()
			s.loggedOut = false
			s.status.Identity = cli.Store.ID.ToNonAD().String()
			s.mu.Unlock()
			go s.connectSupervisor(cli)
		}
	}
	return nil
}

// Stop cleanly disconnects whatsmeow and closes the SQLite session handle.
func (s *Source) Stop(_ context.Context) error {
	s.mu.Lock()
	s.running = false
	s.supervisorCli = nil
	cancel := s.cancelSession
	s.cancelSession = nil
	cli := s.waClient
	s.waClient = nil
	db := s.waDB
	s.waDB = nil
	s.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if cli != nil {
		cli.Disconnect()
	}
	if db != nil {
		_ = db.Close()
	}
	return nil
}

// UpdateConfig hot-reloads filters and pause/resume state without dropping pairing credentials.
func (s *Source) UpdateConfig(cfg config.ChannelConfig) error {
	cfg.Driver = config.DriverWhatsApp
	if err := config.ValidateChannel(&cfg); err != nil {
		return err
	}
	s.mu.Lock()
	wasEnabled := s.cfg.Enabled
	s.cfg = cfg
	s.status.Label = cfg.Label
	s.status.Enabled = cfg.Enabled
	cli := s.waClient
	running := s.running
	dbPath := s.sessionDBPath
	baseCtx := s.baseCtx
	if !cfg.Enabled {
		s.status.Status = "paused"
		s.status.QRPayload = ""
		s.status.PairCode8 = ""
		s.status.Note = "Capture paused (session preserved)."
	} else if s.status.Status == "paused" {
		s.status.Status = "disconnected"
		s.status.Note = "Resuming multi-device session..."
	}
	s.mu.Unlock()

	if !cfg.Enabled {
		if cli != nil && cli.IsConnected() {
			cli.Disconnect()
		}
		return nil
	}
	if !wasEnabled && cfg.Enabled && running {
		if baseCtx == nil {
			baseCtx = context.Background()
		}
		if cli != nil && cli.Store != nil && cli.Store.ID != nil {
			go s.connectSupervisor(cli)
		} else if cli == nil && dbPath != "" {
			if ensured, err := s.ensureClient(baseCtx); err == nil && ensured != nil && ensured.Store != nil && ensured.Store.ID != nil {
				go s.connectSupervisor(ensured)
			}
		}
	}
	return nil
}

// Status returns a snapshot of the live connection and pairing state.
func (s *Source) Status() event.SourceStatus {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := s.status
	st.ChannelID = s.cfg.ID
	st.Label = s.cfg.Label
	st.Enabled = s.cfg.Enabled
	if !s.cfg.Enabled {
		if st.Status != "disconnected" {
			st.Status = "paused"
		}
		st.QRPayload = ""
		st.PairCode8 = ""
		return st
	}
	if s.waClient != nil && s.waClient.Store != nil && s.waClient.Store.ID != nil && s.waClient.IsConnected() {
		st.Status = "connected"
		st.Identity = s.waClient.Store.ID.ToNonAD().String()
		st.QRPayload = ""
		st.PairCode8 = ""
	}
	return st
}

// Pair initiates or refreshes WhatsApp multi-device QR Code and optional 8-digit PairPhone pairing.
func (s *Source) Pair(ctx context.Context, req event.PairingRequest) (event.SourceStatus, error) {
	s.mu.RLock()
	enabled := s.cfg.Enabled
	phoneHint := strings.TrimSpace(req.Phone)
	if phoneHint == "" {
		phoneHint = strings.TrimSpace(s.cfg.Credentials.PhoneHint)
	}
	baseCtx := s.baseCtx
	curCli := s.waClient
	curStatus := s.status
	s.mu.RUnlock()

	if !enabled {
		return event.SourceStatus{}, errors.New("whatsapp: channel is paused; resume before pairing")
	}
	if baseCtx == nil {
		baseCtx = ctx
	}
	if baseCtx == nil {
		baseCtx = context.Background()
	}

	// Already paired and connected
	if curCli != nil && curCli.Store != nil && curCli.Store.ID != nil && curCli.IsConnected() {
		go s.syncJoinedGroups(baseCtx, curCli)
		return s.Status(), nil
	}

	// Reuse active valid QR session and optionally request 8-digit PairPhone code
	if curCli != nil && curCli.IsConnected() && curStatus.Status == "pairing" && curStatus.QRPayload != "" {
		if exp, err := time.Parse(time.RFC3339, curStatus.ExpiresAt); err == nil && time.Now().UTC().Before(exp) {
			if digits := onlyPhoneDigits(phoneHint); len(digits) >= 10 && (s.phoneHint != phoneHint || curStatus.PairCode8 == "") {
				pairCtx, cancel := context.WithTimeout(baseCtx, 8*time.Second)
				code, pErr := curCli.PairPhone(pairCtx, digits, true, whatsmeow.PairClientChrome, "Chrome (macOS)")
				cancel()
				if pErr == nil && code != "" {
					s.mu.Lock()
					s.phoneHint = phoneHint
					s.status.PairCode8 = code
					s.mu.Unlock()
				}
			}
			return s.Status(), nil
		}
	}

	cli, err := s.ensureClient(baseCtx)
	if err != nil {
		return event.SourceStatus{}, err
	}

	// Already paired on disk -> reconnect
	if cli.Store != nil && cli.Store.ID != nil {
		if !cli.IsConnected() {
			if err := cli.Connect(); err != nil {
				return event.SourceStatus{}, err
			}
		}
		go s.syncJoinedGroups(baseCtx, cli)
		s.mu.Lock()
		s.loggedOut = false
		s.status.Status = "connected"
		s.status.Identity = cli.Store.ID.ToNonAD().String()
		s.status.Note = "Multi-device read-only session active."
		running := s.running
		s.mu.Unlock()
		if running {
			go s.connectSupervisor(cli)
		}
		return s.Status(), nil
	}

	if cli.IsConnected() {
		cli.Disconnect()
	}

	qrChan, err := cli.GetQRChannel(baseCtx)
	if err != nil {
		return event.SourceStatus{}, err
	}
	if err := cli.Connect(); err != nil {
		return event.SourceStatus{}, err
	}

	firstCh := make(chan whatsmeow.QRChannelItem, 1)
	sentFirst := false

	go func() {
		for item := range qrChan {
			switch item.Event {
			case whatsmeow.QRChannelEventCode:
				timeout := item.Timeout
				if timeout <= 0 {
					timeout = 60 * time.Second
				}
				exp := time.Now().UTC().Add(timeout).Format(time.RFC3339)
				s.mu.Lock()
				if s.waClient == cli && s.cfg.Enabled {
					s.status.QRPayload = item.Code
					s.status.ExpiresAt = exp
					s.status.Status = "pairing"
					s.status.LastError = ""
					s.status.Note = "Scan in WhatsApp: Linked Devices -> Link a Device (or use 8-digit phone code)."
				}
				s.mu.Unlock()
				if !sentFirst {
					sentFirst = true
					firstCh <- item
				}
			case "success":
				s.mu.Lock()
				stillOwner := s.waClient == cli && s.cfg.Enabled
				running := s.running
				if stillOwner {
					s.loggedOut = false
					s.status.Status = "connected"
					s.status.QRPayload = ""
					s.status.PairCode8 = ""
					s.status.LastError = ""
					if cli.Store != nil && cli.Store.ID != nil {
						s.status.Identity = cli.Store.ID.ToNonAD().String()
					}
					s.status.Note = "Linked in passive read-only mode."
				}
				s.mu.Unlock()
				if stillOwner {
					go s.syncJoinedGroups(baseCtx, cli)
					if running {
						go s.connectSupervisor(cli)
					}
				}
			case "timeout", whatsmeow.QRChannelEventError:
				s.mu.Lock()
				if s.waClient == cli && s.cfg.Enabled && s.status.Status != "connected" {
					s.status.Status = "disconnected"
					s.status.QRPayload = ""
					s.status.PairCode8 = ""
					if item.Error != nil {
						s.status.LastError = item.Error.Error()
						s.status.Note = item.Error.Error()
					} else {
						s.status.Note = "QR Code expired — click Pair to generate a new code."
					}
				}
				s.mu.Unlock()
				if !sentFirst {
					sentFirst = true
					firstCh <- item
				}
			}
		}
	}()

	select {
	case item := <-firstCh:
		if item.Event != whatsmeow.QRChannelEventCode {
			if item.Error != nil {
				return event.SourceStatus{}, item.Error
			}
			return event.SourceStatus{}, fmt.Errorf("whatsapp qr event: %s", item.Event)
		}
	case <-time.After(10 * time.Second):
		return event.SourceStatus{}, errors.New("whatsapp: timed out waiting for QR code")
	}

	if digits := onlyPhoneDigits(phoneHint); len(digits) >= 10 {
		pairCtx, cancel := context.WithTimeout(baseCtx, 8*time.Second)
		code, pErr := cli.PairPhone(pairCtx, digits, true, whatsmeow.PairClientChrome, "Chrome (macOS)")
		cancel()
		s.mu.Lock()
		s.phoneHint = phoneHint
		if pErr == nil && code != "" {
			s.status.PairCode8 = code
		}
		s.mu.Unlock()
	}

	return s.Status(), nil
}

// Revoke unlinks the WhatsApp multi-device session and removes the local SQLite session file.
func (s *Source) Revoke(ctx context.Context) error {
	s.mu.Lock()
	cli := s.waClient
	s.waClient = nil
	s.supervisorCli = nil
	s.loggedOut = false
	db := s.waDB
	s.waDB = nil
	dbPath := s.sessionDBPath
	s.status = event.SourceStatus{
		ChannelID:   s.cfg.ID,
		Label:       s.cfg.Label,
		Driver:      config.DriverWhatsApp,
		ChannelType: event.ChannelWhatsApp,
		Enabled:     s.cfg.Enabled,
		Status:      "disconnected",
		Note:        "Session revoked locally.",
	}
	s.mu.Unlock()

	if ctx == nil {
		ctx = context.Background()
	}
	if cli != nil {
		if cli.IsConnected() && cli.Store != nil && cli.Store.ID != nil {
			lCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			_ = cli.Logout(lCtx)
			cancel()
		}
		cli.Disconnect()
		if cli.Store != nil && cli.Store.ID != nil {
			_ = cli.Store.Delete(ctx)
		}
	}
	if db != nil {
		_ = db.Close()
	}
	if dbPath != "" {
		_ = os.Remove(dbPath)
		_ = os.Remove(dbPath + "-wal")
		_ = os.Remove(dbPath + "-shm")
	}
	return nil
}

func (s *Source) ensureClient(ctx context.Context) (*whatsmeow.Client, error) {
	s.mu.Lock()
	if s.waClient != nil {
		cli := s.waClient
		s.mu.Unlock()
		return cli, nil
	}
	dbPath := s.sessionDBPath
	s.mu.Unlock()

	if dbPath == "" {
		return nil, errors.New("whatsapp: sessionDBPath is required")
	}
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		return nil, err
	}
	dsn := fmt.Sprintf("file:%s?_pragma=foreign_keys(1)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)", dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	_ = os.Chmod(dbPath, 0o600)

	container := sqlstore.NewWithDB(db, "sqlite", waLog.Noop)
	if err := container.Upgrade(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	deviceStore, err := container.GetFirstDevice(ctx)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	cli := whatsmeow.NewClient(deviceStore, waLog.Noop)
	// Strictly passive event handler: zero writes, zero MarkRead, zero SendPresence.
	cli.AddEventHandler(s.handleEvent)

	s.mu.Lock()
	if s.waClient != nil {
		existing := s.waClient
		s.mu.Unlock()
		_ = db.Close()
		return existing, nil
	}
	s.waDB = db
	s.waClient = cli
	s.mu.Unlock()
	return cli, nil
}

// connectSupervisor keeps a paired session connected across network outages and OS boot races.
func (s *Source) connectSupervisor(cli *whatsmeow.Client) {
	if cli == nil {
		return
	}
	s.mu.Lock()
	if !s.running || s.waClient != cli || s.supervisorCli == cli {
		s.mu.Unlock()
		return
	}
	s.supervisorCli = cli
	ctx := s.baseCtx
	baseDelay := s.connectRetryBase
	s.mu.Unlock()

	if ctx == nil {
		ctx = context.Background()
	}
	if baseDelay <= 0 {
		baseDelay = 2 * time.Second
	}
	maxDelay := 30 * time.Second
	if scaled := baseDelay * 16; scaled < maxDelay {
		maxDelay = scaled
	}

	defer func() {
		s.mu.Lock()
		if s.supervisorCli == cli {
			s.supervisorCli = nil
		}
		s.mu.Unlock()
	}()

	delay := baseDelay
	for {
		if ctx.Err() != nil {
			return
		}
		s.mu.RLock()
		running := s.running
		sameCli := s.waClient == cli
		enabled := s.cfg.Enabled
		loggedOut := s.loggedOut
		dialFn := s.connectDialer
		connFn := s.isConnectedFn
		s.mu.RUnlock()

		if !running || !sameCli || loggedOut {
			return
		}
		if cli.Store == nil || cli.Store.ID == nil {
			return
		}
		if dialFn == nil {
			dialFn = func(c *whatsmeow.Client) error { return c.Connect() }
		}
		if connFn == nil {
			connFn = func(c *whatsmeow.Client) bool { return c.IsConnected() }
		}

		waitDur := maxDelay
		if enabled && !connFn(cli) {
			err := dialFn(cli)
			s.mu.RLock()
			stillRunning := s.running && s.waClient == cli && !s.loggedOut
			stillEnabled := s.cfg.Enabled
			s.mu.RUnlock()
			if (!stillRunning || !stillEnabled) && connFn(cli) {
				cli.Disconnect()
			}
			if !stillRunning {
				return
			}
			if err != nil && !errors.Is(err, whatsmeow.ErrAlreadyConnected) {
				s.mu.Lock()
				if s.waClient == cli && s.cfg.Enabled && s.status.Status != "connected" {
					s.status.Status = "disconnected"
					s.status.LastError = err.Error()
					s.status.Note = "Waiting for network to reconnect multi-device session..."
				}
				s.mu.Unlock()
				waitDur = delay
				delay *= 2
				if delay > maxDelay {
					delay = maxDelay
				}
			} else {
				delay = baseDelay
				waitDur = maxDelay
			}
		} else {
			delay = baseDelay
		}

		timer := time.NewTimer(waitDur)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (s *Source) syncJoinedGroups(ctx context.Context, cli *whatsmeow.Client) {
	if cli == nil || !cli.IsConnected() {
		return
	}
	qCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	groups, err := cli.GetJoinedGroups(qCtx)
	if err != nil {
		return
	}
	s.mu.Lock()
	for _, g := range groups {
		if g != nil && strings.TrimSpace(g.Name) != "" {
			s.groupNames[g.JID.String()] = strings.TrimSpace(g.Name)
		}
	}
	s.mu.Unlock()
}

// DiscoverGroups queries joined WhatsApp groups read-only (falling back to cached names when offline).
func (s *Source) DiscoverGroups(ctx context.Context) ([]event.GroupRef, error) {
	s.mu.RLock()
	cli := s.waClient
	s.mu.RUnlock()
	if cli != nil && cli.IsConnected() {
		s.syncJoinedGroups(ctx, cli)
	}
	s.mu.RLock()
	out := make([]event.GroupRef, 0, len(s.groupNames))
	for jid, name := range s.groupNames {
		if strings.TrimSpace(jid) != "" {
			out = append(out, event.GroupRef{ID: jid, Name: name})
		}
	}
	s.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return strings.ToLower(out[i].Name) < strings.ToLower(out[j].Name) })
	return out, nil
}

func (s *Source) handleEvent(rawEvt any) {
	s.mu.RLock()
	baseCtx := s.baseCtx
	cli := s.waClient
	s.mu.RUnlock()
	if baseCtx == nil {
		baseCtx = context.Background()
	}

	switch v := rawEvt.(type) {
	case *events.Connected:
		s.mu.Lock()
		s.loggedOut = false
		s.status.Status = "connected"
		s.status.QRPayload = ""
		s.status.PairCode8 = ""
		s.status.LastError = ""
		if cli != nil && cli.Store != nil && cli.Store.ID != nil {
			s.status.Identity = cli.Store.ID.ToNonAD().String()
		}
		s.status.Note = "Connected (Read-Only)."
		s.mu.Unlock()
		go s.syncJoinedGroups(baseCtx, cli)

	case *events.Disconnected:
		s.mu.Lock()
		if s.status.Status == "connected" {
			s.status.Status = "disconnected"
		}
		s.mu.Unlock()

	case *events.LoggedOut:
		s.mu.Lock()
		s.loggedOut = true
		s.status.Status = "disconnected"
		s.status.Identity = ""
		s.status.Note = "Session logged out on phone — re-pairing required."
		s.mu.Unlock()

	case *events.PairCodeRefresh:
		s.mu.Lock()
		isPairing := s.waClient == cli && s.cfg.Enabled && s.status.Status == "pairing"
		phoneHint := s.phoneHint
		if isPairing && v.ForceManualRefresh {
			s.status.PairCode8 = ""
			s.status.Note = "Pairing code expired — request a new code."
		}
		s.mu.Unlock()
		if isPairing && !v.ForceManualRefresh && cli != nil && cli.IsConnected() {
			if digits := onlyPhoneDigits(phoneHint); len(digits) >= 10 {
				go func(c *whatsmeow.Client, d string) {
					pairCtx, cancel := context.WithTimeout(baseCtx, 8*time.Second)
					defer cancel()
					code, pErr := c.PairPhone(pairCtx, d, false, whatsmeow.PairClientChrome, "Chrome (macOS)")
					s.mu.Lock()
					defer s.mu.Unlock()
					if s.waClient != c || !s.cfg.Enabled || s.status.Status != "pairing" {
						return
					}
					if pErr == nil && code != "" {
						s.status.PairCode8 = code
						s.status.Note = "Pairing code refreshed automatically."
					} else {
						s.status.PairCode8 = ""
					}
				}(cli, digits)
			}
		}

	case *events.JoinedGroup:
		if title := strings.TrimSpace(v.GroupInfo.Name); title != "" {
			s.mu.Lock()
			s.groupNames[v.JID.String()] = title
			s.mu.Unlock()
		}

	case *events.Message:
		s.handleWhatsAppMessage(baseCtx, cli, v, false, nil)

	case *events.FBMessage:
		s.handleFBMessage(baseCtx, cli, v)

	case *events.HistorySync:
		s.handleHistorySync(baseCtx, cli, v)
	}
}

func (s *Source) handleWhatsAppMessage(ctx context.Context, cli *whatsmeow.Client, v *events.Message, isHistorySync bool, localLID map[string]types.JID) {
	s.mu.RLock()
	cfg := s.cfg
	emit := s.emit
	s.mu.RUnlock()
	if !cfg.Enabled || emit == nil || v == nil {
		return
	}
	if pm := findProtocolMessage(v.Message); pm != nil && pm.GetType() == waE2E.ProtocolMessage_LID_MIGRATION_MAPPING_SYNC {
		return
	}
	if isSelfChat(ctx, cli, v.Info.Chat, localLID) {
		return
	}

	// Decrypt SecretEncryptedMessage (MESSAGE_EDIT) BEFORE canonicalizing JIDs (HKDF depends on exact JID).
	resolvedEvt, keep := ResolveSecretEncryptedEdit(ctx, cli, v, localLID)
	if !keep || resolvedEvt == nil {
		return
	}

	chatAlt := v.Info.RecipientAlt
	if !v.Info.IsFromMe && !v.Info.IsGroup && chatAlt.IsEmpty() {
		chatAlt = v.Info.SenderAlt
	}
	canonChat := resolveCanonicalJID(ctx, cli, resolvedEvt.Info.Chat, chatAlt, localLID)
	canonSender := resolveCanonicalJID(ctx, cli, resolvedEvt.Info.Sender, resolvedEvt.Info.SenderAlt, localLID)

	msgCopy := *resolvedEvt
	msgCopy.Info.Chat = canonChat
	msgCopy.Info.Sender = canonSender

	chatJID := canonChat.ToNonAD().String()
	isGroup := msgCopy.Info.IsGroup || strings.HasSuffix(strings.ToLower(chatJID), "@g.us")
	groupTitle := s.resolveGroupTitle(ctx, cli, canonChat, chatJID, isGroup, cfg)

	ev, ok := TranslateMessage(cfg.ID, &msgCopy, groupTitle)
	if !ok {
		return
	}
	if allowed, _ := event.EvaluateFilter(event.ChannelWhatsApp, cfg.Filters, event.FilterCandidate{
		ThreadID:     ev.ThreadID,
		IsGroup:      ev.IsGroup,
		IsNewsletter: strings.HasSuffix(strings.ToLower(ev.ThreadID), "@newsletter"),
		ChatTitle:    ev.Subject,
	}); !allowed {
		return
	}

	ev.SenderName = resolveContactName(ctx, cli, canonSender, ev.SenderName, ev.Direction == event.DirectionOutbound)
	audio := s.maybeDownloadAudio(ctx, cli, msgCopy.Message, ev, isHistorySync)
	_ = emit(ctx, event.IncomingEvent{Event: ev, Audio: audio, IsHistorySync: isHistorySync})
}

func (s *Source) handleFBMessage(ctx context.Context, cli *whatsmeow.Client, v *events.FBMessage) {
	s.mu.RLock()
	cfg := s.cfg
	emit := s.emit
	s.mu.RUnlock()
	if !cfg.Enabled || emit == nil || v == nil {
		return
	}
	if isSelfChat(ctx, cli, v.Info.Chat, nil) {
		return
	}
	chatAlt := v.Info.RecipientAlt
	if !v.Info.IsFromMe && !v.Info.IsGroup && chatAlt.IsEmpty() {
		chatAlt = v.Info.SenderAlt
	}
	canonChat := resolveCanonicalJID(ctx, cli, v.Info.Chat, chatAlt, nil)
	canonSender := resolveCanonicalJID(ctx, cli, v.Info.Sender, v.Info.SenderAlt, nil)

	fbCopy := *v
	fbCopy.Info.Chat = canonChat
	fbCopy.Info.Sender = canonSender

	chatJID := canonChat.ToNonAD().String()
	isGroup := fbCopy.Info.IsGroup || strings.HasSuffix(strings.ToLower(chatJID), "@g.us")
	groupTitle := s.resolveGroupTitle(ctx, cli, canonChat, chatJID, isGroup, cfg)

	ev, ok := TranslateFBMessage(cfg.ID, &fbCopy, groupTitle)
	if !ok {
		return
	}
	if allowed, _ := event.EvaluateFilter(event.ChannelWhatsApp, cfg.Filters, event.FilterCandidate{
		ThreadID:     ev.ThreadID,
		IsGroup:      ev.IsGroup,
		IsNewsletter: strings.HasSuffix(strings.ToLower(ev.ThreadID), "@newsletter"),
		ChatTitle:    ev.Subject,
	}); !allowed {
		return
	}
	ev.SenderName = resolveContactName(ctx, cli, canonSender, ev.SenderName, ev.Direction == event.DirectionOutbound)
	_ = emit(ctx, event.IncomingEvent{Event: ev})
}

func (s *Source) handleHistorySync(ctx context.Context, cli *whatsmeow.Client, v *events.HistorySync) {
	if v == nil || v.Data == nil || cli == nil {
		return
	}
	s.mu.RLock()
	cfg := s.cfg
	emit := s.emit
	s.mu.RUnlock()
	if !cfg.Enabled || emit == nil {
		return
	}

	maxDays := cfg.Filters.EffectiveHistorySyncMaxDays()
	if maxDays < 0 {
		// Default (-1): realtime only, ignore historical sync completely.
		return
	}
	var cutoff time.Time
	if maxDays > 0 {
		cutoff = time.Now().UTC().Add(-time.Duration(maxDays) * 24 * time.Hour)
	}
	maxMsgs := cfg.Filters.HistorySyncMaxMessages
	localLID := buildHistorySyncLIDMap(v.Data.GetPhoneNumberToLidMappings(), v.Data.GetConversations())

	accepted := 0
	for _, conv := range v.Data.GetConversations() {
		if maxMsgs > 0 && accepted >= maxMsgs {
			break
		}
		rawChat, err := types.ParseJID(conv.GetID())
		if err != nil || rawChat.IsEmpty() {
			continue
		}
		var altPN types.JID
		if pnStr := strings.TrimSpace(conv.GetPnJID()); pnStr != "" {
			if p, pErr := types.ParseJID(pnStr); pErr == nil {
				altPN = p
			}
		}
		if isSelfChat(ctx, cli, rawChat, localLID) || (!altPN.IsEmpty() && isSelfChat(ctx, cli, altPN, localLID)) {
			continue
		}

		canonChat := resolveCanonicalJID(ctx, cli, rawChat, altPN, localLID)
		cleanJID := canonChat.ToNonAD().String()
		isGroup := strings.HasSuffix(strings.ToLower(cleanJID), "@g.us")
		title := strings.TrimSpace(conv.GetName())
		if title == "" {
			title = strings.TrimSpace(conv.GetDisplayName())
		}
		if isGroup && title != "" {
			s.mu.Lock()
			s.groupNames[cleanJID] = title
			s.mu.Unlock()
		}
		if allowed, _ := event.EvaluateFilter(event.ChannelWhatsApp, cfg.Filters, event.FilterCandidate{
			ThreadID:     cleanJID,
			IsGroup:      isGroup,
			IsNewsletter: strings.HasSuffix(strings.ToLower(cleanJID), "@newsletter"),
			ChatTitle:    title,
		}); !allowed {
			continue
		}

		for _, hm := range conv.GetMessages() {
			if maxMsgs > 0 && accepted >= maxMsgs {
				break
			}
			webMsg := hm.GetMessage()
			if webMsg == nil {
				continue
			}
			parsed, pErr := cli.ParseWebMessage(rawChat, webMsg)
			if pErr != nil || parsed == nil {
				continue
			}
			if !cutoff.IsZero() && !parsed.Info.Timestamp.IsZero() && parsed.Info.Timestamp.UTC().Before(cutoff) {
				continue
			}
			s.handleWhatsAppMessage(ctx, cli, parsed, true, localLID)
			accepted++
		}
	}
}

func (s *Source) resolveGroupTitle(ctx context.Context, cli *whatsmeow.Client, chatJID types.JID, cleanJID string, isGroup bool, cfg config.ChannelConfig) string {
	if !isGroup {
		return ""
	}
	s.mu.RLock()
	title := s.groupNames[cleanJID]
	tried := s.groupInfoTried[cleanJID]
	s.mu.RUnlock()
	if title != "" || tried || !cfg.Enabled || cfg.Filters.ShouldIgnoreGroups() || cli == nil || !cli.IsConnected() {
		return title
	}
	s.mu.Lock()
	s.groupInfoTried[cleanJID] = true
	s.mu.Unlock()

	gCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if gInfo, err := cli.GetGroupInfo(gCtx, chatJID.ToNonAD()); err == nil && gInfo != nil {
		if resolved := strings.TrimSpace(gInfo.Name); resolved != "" {
			s.mu.Lock()
			s.groupNames[cleanJID] = resolved
			s.mu.Unlock()
			return resolved
		}
	}
	return ""
}

func (s *Source) isVoiceOnly() bool {
	if s.voiceOnly == nil {
		return true
	}
	return s.voiceOnly()
}

func (s *Source) maybeDownloadAudio(ctx context.Context, cli *whatsmeow.Client, rawMsg *waE2E.Message, ev event.Event, isHistorySync bool) *event.AudioPayload {
	if rawMsg == nil || ev.EventType != event.EventMessageCreated || !ev.HasAudio() {
		return nil
	}
	if s.needAudio == nil || !s.needAudio() {
		return nil
	}
	// Skip downloading expired CDN audio from old history sync messages.
	if isHistorySync {
		if ts, err := time.Parse(time.RFC3339, ev.OccurredAt); err == nil && time.Since(ts) > 24*time.Hour {
			return nil
		}
	}

	var audioAtt event.Attachment
	foundAudio := false
	for _, a := range ev.Attachments {
		if a.Kind == "audio" || strings.HasPrefix(strings.ToLower(a.MimeType), "audio/") {
			audioAtt = a
			foundAudio = true
			break
		}
	}
	if !foundAudio {
		return nil
	}
	// Strictly restrict binary download to native PTT voice notes when VoiceOnly is enabled.
	if s.isVoiceOnly() && !audioAtt.IsVoice {
		return nil
	}

	maxBytes := int64(5 << 20)
	if s.audioMaxBytes != nil {
		if m := s.audioMaxBytes(); m > 0 {
			maxBytes = m
		}
	}
	if audioAtt.SizeBytes > maxBytes {
		return nil
	}

	inner := unwrapMessage(rawMsg)
	dlCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	var data []byte
	var err error
	s.mu.RLock()
	dlFn := s.mediaDownloader
	s.mu.RUnlock()

	switch {
	case dlFn != nil:
		data, err = dlFn(dlCtx, inner)
	case cli != nil && cli.IsConnected():
		data, err = cli.DownloadAny(dlCtx, inner)
	default:
		return nil
	}
	if err != nil || len(data) == 0 || int64(len(data)) > maxBytes {
		for i := range data {
			data[i] = 0
		}
		return nil
	}

	mime := audioAtt.MimeType
	if mime == "" {
		mime = "audio/ogg; codecs=opus"
	}
	fileName := audioAtt.FileName
	if fileName == "" {
		fileName = "voice.ogg"
	}
	return &event.AudioPayload{
		Data:            data,
		MimeType:        mime,
		FileName:        fileName,
		DurationSeconds: audioAtt.DurationSeconds,
		IsVoice:         audioAtt.IsVoice,
	}
}

func resolveContactName(ctx context.Context, cli *whatsmeow.Client, sender types.JID, pushName string, isOutbound bool) string {
	if cli != nil && cli.Store != nil && cli.Store.Contacts != nil && !sender.IsEmpty() {
		if info, err := cli.Store.Contacts.GetContact(ctx, sender.ToNonAD()); err == nil && info.Found {
			for _, candidate := range []string{info.FullName, info.BusinessName, info.FirstName, info.PushName} {
				if v := strings.TrimSpace(candidate); v != "" {
					return v
				}
			}
		}
	}
	if v := strings.TrimSpace(pushName); v != "" {
		return v
	}
	if isOutbound && cli != nil && cli.Store != nil {
		return strings.TrimSpace(cli.Store.PushName)
	}
	return ""
}

func onlyPhoneDigits(raw string) string {
	var b strings.Builder
	for _, r := range raw {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	return b.String()
}
