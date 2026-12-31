package telegram

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/auth"
	"github.com/gotd/td/telegram/auth/qrlogin"
	"github.com/gotd/td/telegram/downloader"
	"github.com/gotd/td/tg"

	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/event"
	"github.com/fratuci-labs/mirrortap/internal/storage"
)

// UserbotOptions configures a passive Telegram MTProto userbot source.
type UserbotOptions struct {
	Store         *storage.Store
	NeedAudio     func() bool
	VoiceOnly     func() bool
	AudioMaxBytes func() int64
}

type cachedUser struct {
	ID         int64  `json:"id"`
	AccessHash int64  `json:"access_hash"`
	FirstName  string `json:"first_name"`
	LastName   string `json:"last_name"`
	Username   string `json:"username"`
	Phone      string `json:"phone,omitempty"`
	IsBot      bool   `json:"is_bot,omitempty"`
}

func (u cachedUser) displayName() string {
	full := strings.TrimSpace(u.FirstName + " " + u.LastName)
	if full != "" {
		return full
	}
	if strings.TrimSpace(u.Username) != "" {
		return "@" + strings.TrimLeft(strings.TrimSpace(u.Username), "@")
	}
	if strings.TrimSpace(u.Phone) != "" {
		return "+" + strings.TrimLeft(strings.TrimSpace(u.Phone), "+")
	}
	return ""
}

type msgThreadRef struct {
	ChatKey     int64  `json:"chat_key"`
	ThreadID    string `json:"thread_id"`
	IsGroup     bool   `json:"is_group"`
	GroupTitle  string `json:"group_title,omitempty"`
	UpdatedUnix int64  `json:"u"`
}

type persistedMeta struct {
	OwnUserID       int64                `json:"own_user_id,omitempty"`
	OwnDisplay      string               `json:"own_display,omitempty"`
	InitialSyncDone bool                 `json:"initial_sync_done,omitempty"`
	LastPts         int                  `json:"last_pts,omitempty"`
	LastQts         int                  `json:"last_qts,omitempty"`
	LastDate        int                  `json:"last_date,omitempty"`
	Users           map[int64]cachedUser `json:"users,omitempty"`
	Groups          map[string]string    `json:"groups,omitempty"`
	MsgThreads      map[int]msgThreadRef `json:"msg_threads,omitempty"`
}

type updatesCatchUpClient interface {
	UpdatesGetState(ctx context.Context) (*tg.UpdatesState, error)
	UpdatesGetDifference(ctx context.Context, request *tg.UpdatesGetDifferenceRequest) (tg.UpdatesDifferenceClass, error)
}

type twoFARequest struct {
	password string
	reply    chan error
}

type phoneCodeRequest struct {
	code  string
	reply chan error
}

// sqliteSessionStorage adapts storage.Store to gotd's session.Storage interface.
type sqliteSessionStorage struct {
	store     *storage.Store
	channelID string
}

func (s *sqliteSessionStorage) LoadSession(ctx context.Context) ([]byte, error) {
	if s.store == nil {
		return nil, session.ErrNotFound
	}
	data, err := s.store.LoadMTProtoSession(ctx, s.channelID)
	if errors.Is(err, storage.ErrNotFound) {
		return nil, session.ErrNotFound
	}
	return data, err
}

func (s *sqliteSessionStorage) StoreSession(ctx context.Context, data []byte) error {
	if s.store == nil {
		return nil
	}
	return s.store.StoreMTProtoSession(ctx, s.channelID, data)
}

// UserbotSource implements a strictly read-only Telegram MTProto userbot via gotd/td (CGO_ENABLED=0).
// It NEVER calls MessagesSendMessage, MessagesReadHistory, ChannelsReadHistory, or AccountUpdateStatus.
type UserbotSource struct {
	mu              sync.RWMutex
	cfg             config.ChannelConfig
	store           *storage.Store
	needAudio       func() bool
	voiceOnly       func() bool
	audioMaxBytes   func() int64
	mediaDownloader func(ctx context.Context, loc tg.InputFileLocationClass) ([]byte, error)
	emit            event.EventSink

	status       event.SourceStatus
	running      bool
	baseCtx      context.Context
	cancelSource context.CancelFunc
	cancelLoop   context.CancelFunc
	loopGen      uint64
	phoneCodeCh  chan phoneCodeRequest
	twoFACh      chan twoFARequest
	liveAPI      *tg.Client

	metaDirty       bool
	ownUserID       int64
	ownDisplay      string
	initialSyncDone bool
	lastPts         int
	lastQts         int
	lastDate        int
	users           map[int64]cachedUser
	groups          map[string]string
	msgThreads      map[int]msgThreadRef
}

// NewUserbot constructs a passive Telegram MTProto userbot source backed by SQLite.
func NewUserbot(cfg config.ChannelConfig, opts UserbotOptions) (*UserbotSource, error) {
	cfg.Driver = config.DriverTelegram
	if err := config.ValidateChannel(&cfg); err != nil {
		return nil, err
	}
	src := &UserbotSource{
		cfg:           cfg,
		store:         opts.Store,
		needAudio:     opts.NeedAudio,
		voiceOnly:     opts.VoiceOnly,
		audioMaxBytes: opts.AudioMaxBytes,
		users:         make(map[int64]cachedUser),
		groups:        make(map[string]string),
		msgThreads:    make(map[int]msgThreadRef),
		status: event.SourceStatus{
			ChannelID:   cfg.ID,
			Label:       cfg.Label,
			Driver:      config.DriverTelegram,
			ChannelType: event.ChannelTelegram,
			Enabled:     cfg.Enabled,
			Status:      "disconnected",
		},
	}
	src.loadMeta()
	return src, nil
}

func (s *UserbotSource) ID() string     { return s.cfg.ID }
func (s *UserbotSource) Driver() string { return config.DriverTelegram }

// DiscoverGroups lists joined Telegram groups/supergroups read-only via MessagesGetDialogs (or cached metadata).
func (s *UserbotSource) DiscoverGroups(ctx context.Context) ([]event.GroupRef, error) {
	s.mu.RLock()
	api := s.liveAPI
	s.mu.RUnlock()
	if api != nil {
		qCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		res, err := api.MessagesGetDialogs(qCtx, &tg.MessagesGetDialogsRequest{
			OffsetPeer: &tg.InputPeerEmpty{},
			Limit:      80,
		})
		cancel()
		if err == nil && res != nil {
			users, chats := extractDialogsEntities(res)
			s.absorbEntities(tg.EntitiesFrom(users, chats))
			s.saveMeta()
		}
	}
	s.mu.RLock()
	out := make([]event.GroupRef, 0, len(s.groups))
	for id, title := range s.groups {
		if strings.TrimSpace(id) != "" && strings.TrimSpace(title) != "" {
			out = append(out, event.GroupRef{ID: id, Name: title})
		}
	}
	s.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return strings.ToLower(out[i].Name) < strings.ToLower(out[j].Name) })
	return out, nil
}

func (s *UserbotSource) Status() event.SourceStatus {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := s.status
	st.ChannelID = s.cfg.ID
	st.Label = s.cfg.Label
	st.Enabled = s.cfg.Enabled
	if !s.cfg.Enabled && st.Status != "disconnected" {
		st.Status = "paused"
		st.QRPayload = ""
	}
	return st
}

func (s *UserbotSource) loadMeta() {
	if s.store == nil {
		return
	}
	raw, err := s.store.GetCursor(s.cfg.ID, "mtproto:meta")
	if err != nil || raw == "" {
		return
	}
	var parsed persistedMeta
	if json.Unmarshal([]byte(raw), &parsed) != nil {
		return
	}
	s.ownUserID = parsed.OwnUserID
	s.ownDisplay = parsed.OwnDisplay
	s.initialSyncDone = parsed.InitialSyncDone
	s.lastPts = parsed.LastPts
	s.lastQts = parsed.LastQts
	s.lastDate = parsed.LastDate
	for k, v := range parsed.Users {
		s.users[k] = v
	}
	for k, v := range parsed.Groups {
		if strings.TrimSpace(v) != "" {
			s.groups[k] = v
		}
	}
	for k, v := range parsed.MsgThreads {
		s.msgThreads[k] = v
	}
}

func (s *UserbotSource) saveMeta() {
	if s.store == nil {
		return
	}
	s.mu.Lock()
	if len(s.msgThreads) > 6000 {
		type kv struct {
			id int
			ts int64
		}
		all := make([]kv, 0, len(s.msgThreads))
		for id, ref := range s.msgThreads {
			all = append(all, kv{id: id, ts: ref.UpdatedUnix})
		}
		sort.Slice(all, func(i, j int) bool { return all[i].ts < all[j].ts })
		for i := 0; i < len(all)-4000; i++ {
			delete(s.msgThreads, all[i].id)
		}
	}
	snap := persistedMeta{
		OwnUserID:       s.ownUserID,
		OwnDisplay:      s.ownDisplay,
		InitialSyncDone: s.initialSyncDone,
		LastPts:         s.lastPts,
		LastQts:         s.lastQts,
		LastDate:        s.lastDate,
		Users:           make(map[int64]cachedUser, len(s.users)),
		Groups:          make(map[string]string, len(s.groups)),
		MsgThreads:      make(map[int]msgThreadRef, len(s.msgThreads)),
	}
	for k, v := range s.users {
		snap.Users[k] = v
	}
	for k, v := range s.groups {
		snap.Groups[k] = v
	}
	for k, v := range s.msgThreads {
		snap.MsgThreads[k] = v
	}
	s.metaDirty = false
	chID := s.cfg.ID
	s.mu.Unlock()

	if raw, err := json.Marshal(snap); err == nil {
		_ = s.store.SetCursor(chID, "mtproto:meta", string(raw))
	}
}

// UpdatesCursorSnapshot returns the persisted MTProto (pts, qts, date) cursor.
func (s *UserbotSource) UpdatesCursorSnapshot() (pts, qts, date int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lastPts, s.lastQts, s.lastDate
}

func (s *UserbotSource) Start(ctx context.Context, emit event.EventSink) error {
	s.mu.Lock()
	s.emit = emit
	s.running = true
	if s.cancelSource != nil {
		s.cancelSource()
	}
	srcCtx, cancel := context.WithCancel(ctx)
	s.baseCtx = srcCtx
	s.cancelSource = cancel
	cfg := s.cfg
	s.mu.Unlock()

	if cfg.Enabled && s.store != nil && cfg.Credentials.TelegramAppID > 0 && strings.TrimSpace(cfg.Credentials.TelegramAppHash) != "" {
		if data, err := s.store.LoadMTProtoSession(srcCtx, cfg.ID); err == nil && len(data) > 0 {
			s.launchClientLoop(srcCtx, cfg.Credentials.TelegramAppID, strings.TrimSpace(cfg.Credentials.TelegramAppHash), false, "", nil)
		}
	}
	return nil
}

func (s *UserbotSource) Stop(_ context.Context) error {
	s.mu.Lock()
	s.running = false
	cancelLoop := s.cancelLoop
	s.cancelLoop = nil
	cancelSrc := s.cancelSource
	s.cancelSource = nil
	s.liveAPI = nil
	dirty := s.metaDirty
	s.mu.Unlock()

	if cancelLoop != nil {
		cancelLoop()
	}
	if cancelSrc != nil {
		cancelSrc()
	}
	if dirty {
		s.saveMeta()
	}
	return nil
}

func (s *UserbotSource) UpdateConfig(cfg config.ChannelConfig) error {
	cfg.Driver = config.DriverTelegram
	if err := config.ValidateChannel(&cfg); err != nil {
		return err
	}
	s.mu.Lock()
	wasEnabled := s.cfg.Enabled
	s.cfg = cfg
	cancelLoop := s.cancelLoop
	running := s.running
	baseCtx := s.baseCtx
	if !cfg.Enabled {
		s.cancelLoop = nil
		s.liveAPI = nil
		s.status.Status = "paused"
		s.status.QRPayload = ""
		s.status.Note = "Telegram capture paused (session preserved)."
	} else if s.status.Status == "paused" {
		s.status.Status = "disconnected"
		s.status.Note = "Resuming Telegram session..."
	}
	s.mu.Unlock()

	if !cfg.Enabled {
		if cancelLoop != nil {
			cancelLoop()
		}
		return nil
	}
	if !wasEnabled && cfg.Enabled && running && s.store != nil && cfg.Credentials.TelegramAppID > 0 && strings.TrimSpace(cfg.Credentials.TelegramAppHash) != "" {
		if baseCtx == nil {
			baseCtx = context.Background()
		}
		if data, err := s.store.LoadMTProtoSession(baseCtx, cfg.ID); err == nil && len(data) > 0 {
			s.launchClientLoop(baseCtx, cfg.Credentials.TelegramAppID, strings.TrimSpace(cfg.Credentials.TelegramAppHash), false, "", nil)
		}
	}
	return nil
}

// Pair supports QR Code login, Phone number code login, and 2FA SRP password completion.
func (s *UserbotSource) Pair(ctx context.Context, req event.PairingRequest) (event.SourceStatus, error) {
	s.mu.RLock()
	enabled := s.cfg.Enabled
	creds := s.cfg.Credentials
	baseCtx := s.baseCtx
	curSt := s.status
	phoneCodeCh := s.phoneCodeCh
	twoFACh := s.twoFACh
	s.mu.RUnlock()

	if !enabled {
		return event.SourceStatus{}, errors.New("telegram_userbot: channel is paused; resume before pairing")
	}
	if baseCtx == nil {
		baseCtx = ctx
	}
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	if curSt.Status == "connected" {
		return s.Status(), nil
	}

	// Step 2FA password completion
	if curSt.Status == "awaiting_2fa" && strings.TrimSpace(req.Password2FA) != "" {
		if twoFACh == nil {
			return event.SourceStatus{}, errors.New("telegram_userbot: 2FA session expired; restart pairing")
		}
		reply := make(chan error, 1)
		select {
		case twoFACh <- twoFARequest{password: strings.TrimSpace(req.Password2FA), reply: reply}:
		case <-time.After(3 * time.Second):
			return event.SourceStatus{}, errors.New("telegram_userbot: timeout delivering 2FA password")
		}
		select {
		case err := <-reply:
			if err != nil {
				return s.Status(), fmt.Errorf("telegram_userbot: 2FA failed: %w", err)
			}
			return s.Status(), nil
		case <-time.After(15 * time.Second):
			return s.Status(), errors.New("telegram_userbot: timeout waiting for Telegram 2FA confirmation")
		}
	}

	// Step Phone code verification
	cleanCode := normalizeAuthCode(req.AuthCode)
	if curSt.Status == "awaiting_code" && cleanCode != "" {
		if phoneCodeCh == nil {
			return event.SourceStatus{}, errors.New("telegram_userbot: phone login session expired; request a new code")
		}
		reply := make(chan error, 1)
		select {
		case phoneCodeCh <- phoneCodeRequest{code: cleanCode, reply: reply}:
		case <-time.After(3 * time.Second):
			return event.SourceStatus{}, errors.New("telegram_userbot: timeout delivering auth code")
		}
		select {
		case err := <-reply:
			if err != nil {
				return s.Status(), fmt.Errorf("telegram_userbot: %w", err)
			}
			return s.Status(), nil
		case <-time.After(15 * time.Second):
			return s.Status(), errors.New("telegram_userbot: timeout waiting for Telegram code confirmation")
		}
	}

	appID := creds.TelegramAppID
	appHash := strings.TrimSpace(creds.TelegramAppHash)
	if appID <= 0 || appHash == "" {
		return event.SourceStatus{}, errors.New("telegram_userbot: telegram_app_id and telegram_app_hash are required (obtain at https://my.telegram.org)")
	}

	cleanPhone := ""
	if strings.TrimSpace(req.Phone) != "" {
		var pErr error
		cleanPhone, pErr = normalizePhone(req.Phone)
		if pErr != nil {
			return event.SourceStatus{}, pErr
		}
	}

	// Reuse active QR token if still valid
	if cleanPhone == "" && curSt.Status == "pairing" && curSt.QRPayload != "" {
		if exp, err := time.Parse(time.RFC3339, curSt.ExpiresAt); err == nil && time.Now().UTC().Add(3*time.Second).Before(exp) {
			return s.Status(), nil
		}
	}

	firstCh := make(chan event.SourceStatus, 1)
	s.launchClientLoop(baseCtx, appID, appHash, true, cleanPhone, firstCh)

	select {
	case st := <-firstCh:
		if st.Status == "error" {
			return event.SourceStatus{}, errors.New("telegram_userbot: " + st.LastError)
		}
		return st, nil
	case <-time.After(15 * time.Second):
		st := s.Status()
		if st.QRPayload != "" || st.Status == "connected" || st.Status == "awaiting_2fa" || st.Status == "awaiting_code" {
			return st, nil
		}
		return event.SourceStatus{}, errors.New("telegram_userbot: timeout waiting for Telegram servers")
	}
}

// Revoke logs out the Telegram MTProto session and deletes stored session/cursors from SQLite.
func (s *UserbotSource) Revoke(ctx context.Context) error {
	s.mu.Lock()
	api := s.liveAPI
	s.liveAPI = nil
	cancelLoop := s.cancelLoop
	s.cancelLoop = nil
	chID := s.cfg.ID
	s.ownUserID = 0
	s.ownDisplay = ""
	s.initialSyncDone = false
	s.lastPts, s.lastQts, s.lastDate = 0, 0, 0
	s.users = make(map[int64]cachedUser)
	s.msgThreads = make(map[int]msgThreadRef)
	s.status.Status = "disconnected"
	s.status.Identity = ""
	s.status.QRPayload = ""
	s.status.Note = "Telegram session revoked locally."
	s.mu.Unlock()

	if ctx == nil {
		ctx = context.Background()
	}
	if api != nil {
		lCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
		_, _ = api.AuthLogOut(lCtx)
		cancel()
	}
	if cancelLoop != nil {
		cancelLoop()
	}
	if s.store != nil {
		_ = s.store.DeleteMTProtoSession(ctx, chID)
		_ = s.store.DeleteCursor(chID, "mtproto:meta")
	}
	return nil
}

func (s *UserbotSource) launchClientLoop(
	parentCtx context.Context,
	appID int,
	appHash string,
	allowInteractive bool,
	phoneForCode string,
	firstCh chan<- event.SourceStatus,
) {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	s.mu.Lock()
	if s.cancelLoop != nil {
		s.cancelLoop()
	}
	loopCtx, cancel := context.WithCancel(parentCtx)
	s.cancelLoop = cancel
	s.loopGen++
	gen := s.loopGen
	phoneCodeCh := make(chan phoneCodeRequest, 1)
	twoFACh := make(chan twoFARequest, 1)
	s.phoneCodeCh = phoneCodeCh
	s.twoFACh = twoFACh
	chID := s.cfg.ID
	s.mu.Unlock()

	var once sync.Once
	notifyFirst := func(st event.SourceStatus) {
		if firstCh != nil {
			once.Do(func() {
				select {
				case firstCh <- st:
				default:
				}
			})
		}
	}

	go func() {
		dispatcher := tg.NewUpdateDispatcher()
		loggedIn := qrlogin.OnLoginToken(&dispatcher)

		dispatcher.OnAnyNewMessage(func(uCtx context.Context, e tg.Entities, msg tg.MessageClass) error {
			s.handleMTProtoMessage(uCtx, e, msg, event.EventMessageCreated, false)
			return nil
		})
		dispatcher.OnAnyEditMessage(func(uCtx context.Context, e tg.Entities, msg tg.MessageClass) error {
			s.handleMTProtoMessage(uCtx, e, msg, event.EventMessageEdited, false)
			return nil
		})
		dispatcher.OnAnyDeleteMessages(func(uCtx context.Context, e tg.Entities, channelID int64, ids []int) error {
			s.handleDeletedMessages(uCtx, e, channelID, ids)
			return nil
		})

		updateHandler := telegram.UpdateHandlerFunc(func(uCtx context.Context, updates tg.UpdatesClass) error {
			switch u := updates.(type) {
			case *tg.UpdateShortMessage:
				msg := &tg.Message{
					Out:     u.Out,
					ID:      u.ID,
					PeerID:  &tg.PeerUser{UserID: u.UserID},
					Message: u.Message,
					Date:    u.Date,
				}
				if !u.Out {
					msg.FromID = &tg.PeerUser{UserID: u.UserID}
				}
				s.handleMTProtoMessage(uCtx, tg.Entities{Short: true}, msg, event.EventMessageCreated, false)
				s.recordUpdatesState(u.Pts, 0, u.Date)
				return nil
			case *tg.UpdateShortChatMessage:
				msg := &tg.Message{
					Out:     u.Out,
					ID:      u.ID,
					PeerID:  &tg.PeerChat{ChatID: u.ChatID},
					FromID:  &tg.PeerUser{UserID: u.FromID},
					Message: u.Message,
					Date:    u.Date,
				}
				s.handleMTProtoMessage(uCtx, tg.Entities{Short: true}, msg, event.EventMessageCreated, false)
				s.recordUpdatesState(u.Pts, 0, u.Date)
				return nil
			default:
				s.advanceStateFromUpdates(updates)
				return dispatcher.Handle(uCtx, updates)
			}
		})

		cli := telegram.NewClient(appID, appHash, telegram.Options{
			SessionStorage: &sqliteSessionStorage{store: s.store, channelID: chID},
			UpdateHandler:  updateHandler,
			Device: telegram.DeviceConfig{
				DeviceModel:    "MirrorTap (Read-Only)",
				SystemVersion:  "Passive Gateway",
				AppVersion:     "1.0.0",
				SystemLangCode: "en",
				LangCode:       "en",
			},
		})

		runErr := cli.Run(loopCtx, func(runCtx context.Context) error {
			api := cli.API()
			status, err := cli.Auth().Status(runCtx)
			if err != nil {
				return err
			}

			var authedUser *tg.User
			if status.Authorized {
				authedUser = status.User
			} else {
				if !allowInteractive {
					return nil
				}
				if phoneForCode != "" {
					sentClass, sendErr := cli.Auth().SendCode(runCtx, phoneForCode, auth.SendCodeOptions{})
					if sendErr != nil {
						return sendErr
					}
					switch sent := sentClass.(type) {
					case *tg.AuthSentCodeSuccess:
						if authObj, ok := sent.Authorization.(*tg.AuthAuthorization); ok {
							if u, okU := authObj.GetUser().AsNotEmpty(); okU {
								authedUser = u
							}
						}
					case *tg.AuthSentCode:
						s.mu.Lock()
						if s.loopGen == gen && s.cfg.Enabled {
							s.status.Status = "awaiting_code"
							s.status.QRPayload = ""
							s.status.ExpiresAt = time.Now().UTC().Add(5 * time.Minute).Format(time.RFC3339)
							s.status.Note = "Verification code sent to your Telegram app. Enter the code to complete login."
						}
						st := s.status
						s.mu.Unlock()
						notifyFirst(st)
						authedUser, err = s.awaitPhoneCode(runCtx, cli, api, gen, phoneForCode, sent.PhoneCodeHash, phoneCodeCh, twoFACh)
						if err != nil {
							return err
						}
					default:
						return errors.New("unexpected SendCode response")
					}
				} else {
					authorization, qrErr := cli.QR().Auth(runCtx, loggedIn, func(_ context.Context, token qrlogin.Token) error {
						exp := token.Expires().UTC()
						if exp.IsZero() {
							exp = time.Now().UTC().Add(30 * time.Second)
						}
						s.mu.Lock()
						if s.loopGen == gen && s.cfg.Enabled {
							s.status.Status = "pairing"
							s.status.QRPayload = token.URL()
							s.status.ExpiresAt = exp.Format(time.RFC3339)
							s.status.Note = "In Telegram: Settings -> Devices -> Link Desktop Device (or log in by phone number)."
						}
						st := s.status
						s.mu.Unlock()
						notifyFirst(st)
						return nil
					})
					if qrErr != nil {
						if errors.Is(qrErr, auth.ErrPasswordAuthNeeded) || strings.Contains(qrErr.Error(), "SESSION_PASSWORD_NEEDED") {
							s.mu.Lock()
							if s.loopGen == gen && s.cfg.Enabled {
								s.status.Status = "awaiting_2fa"
								s.status.QRPayload = ""
								s.status.ExpiresAt = time.Now().UTC().Add(5 * time.Minute).Format(time.RFC3339)
								s.status.Note = "QR scanned! Enter your Telegram 2FA password to finish linking."
							}
							st := s.status
							s.mu.Unlock()
							notifyFirst(st)
							authedUser, err = s.awaitTwoFA(runCtx, cli, gen, twoFACh)
							if err != nil {
								return err
							}
						} else {
							return qrErr
						}
					} else if u, ok := authorization.GetUser().AsNotEmpty(); ok {
						authedUser = u
					}
				}
			}

			if authedUser == nil {
				if stAfter, sErr := cli.Auth().Status(runCtx); sErr == nil && stAfter.Authorized {
					authedUser = stAfter.User
				}
			}

			s.recordAuthenticatedSelf(gen, api, authedUser)
			notifyFirst(s.Status())

			s.mu.RLock()
			savedPts, savedQts, savedDate := s.lastPts, s.lastQts, s.lastDate
			s.mu.RUnlock()

			if stNow, stErr := api.UpdatesGetState(runCtx); stErr == nil && stNow != nil && savedPts == 0 {
				s.recordUpdatesState(stNow.Pts, stNow.Qts, stNow.Date)
			}
			go s.syncDialogsAndCatchUp(runCtx, api, savedPts, savedQts, savedDate)

			keepAlive := time.NewTicker(45 * time.Second)
			defer keepAlive.Stop()
			defer s.saveMeta()
			for {
				select {
				case <-runCtx.Done():
					return nil
				case <-keepAlive.C:
					if stNow, stErr := api.UpdatesGetState(runCtx); stErr == nil && stNow != nil {
						s.recordUpdatesState(stNow.Pts, stNow.Qts, stNow.Date)
					}
					s.mu.RLock()
					dirty := s.metaDirty
					s.mu.RUnlock()
					if dirty {
						s.saveMeta()
					}
				}
			}
		})

		s.mu.Lock()
		if s.loopGen == gen {
			s.liveAPI = nil
			if s.cfg.Enabled && s.status.Status != "paused" {
				s.status.Status = "disconnected"
				s.status.QRPayload = ""
				if runErr != nil && !errors.Is(runErr, context.Canceled) {
					s.status.LastError = runErr.Error()
					s.status.Note = runErr.Error()
				}
			}
		}
		st := s.status
		s.mu.Unlock()
		if runErr != nil && !errors.Is(runErr, context.Canceled) {
			st.Status = "error"
			st.LastError = runErr.Error()
			notifyFirst(st)
		}
	}()
}

func (s *UserbotSource) awaitPhoneCode(ctx context.Context, cli *telegram.Client, api *tg.Client, gen uint64, phone, hash string, codeCh <-chan phoneCodeRequest, twoFACh <-chan twoFARequest) (*tg.User, error) {
	timer := time.NewTimer(5 * time.Minute)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
			return nil, errors.New("phone verification code timed out")
		case req := <-codeCh:
			authRes, err := cli.Auth().SignIn(ctx, phone, req.code, hash)
			if err != nil {
				if errors.Is(err, auth.ErrPasswordAuthNeeded) || strings.Contains(err.Error(), "SESSION_PASSWORD_NEEDED") {
					s.mu.Lock()
					if s.loopGen == gen && s.cfg.Enabled {
						s.status.Status = "awaiting_2fa"
						s.status.Note = "Code accepted! Enter your Telegram 2FA password."
					}
					s.mu.Unlock()
					req.reply <- nil
					return s.awaitTwoFA(ctx, cli, gen, twoFACh)
				}
				req.reply <- err
				if strings.Contains(err.Error(), "PHONE_CODE_EXPIRED") {
					return nil, err
				}
				continue
			}
			var u *tg.User
			if authRes != nil {
				if notEmpty, ok := authRes.GetUser().AsNotEmpty(); ok {
					u = notEmpty
				}
			}
			s.recordAuthenticatedSelf(gen, api, u)
			req.reply <- nil
			return u, nil
		}
	}
}

func (s *UserbotSource) awaitTwoFA(ctx context.Context, cli *telegram.Client, gen uint64, twoFACh <-chan twoFARequest) (*tg.User, error) {
	timer := time.NewTimer(5 * time.Minute)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
			return nil, errors.New("2FA confirmation timed out")
		case req := <-twoFACh:
			authRes, err := cli.Auth().Password(ctx, req.password)
			if err != nil {
				req.reply <- err
				continue
			}
			var u *tg.User
			if authRes != nil {
				if notEmpty, ok := authRes.GetUser().AsNotEmpty(); ok {
					u = notEmpty
				}
			}
			s.recordAuthenticatedSelf(gen, cli.API(), u)
			req.reply <- nil
			return u, nil
		}
	}
}

func (s *UserbotSource) recordAuthenticatedSelf(gen uint64, api *tg.Client, u *tg.User) {
	var uid int64
	var label, ownName string
	if u != nil {
		uid = u.ID
		ownName = strings.TrimSpace(u.FirstName + " " + u.LastName)
		if u.Username != "" {
			label = "@" + strings.TrimLeft(u.Username, "@")
		} else if ownName != "" {
			label = ownName
		} else {
			label = fmt.Sprintf("tg_user:%d", uid)
		}
	}
	s.mu.Lock()
	if uid != 0 {
		s.ownUserID = uid
	}
	if ownName != "" {
		s.ownDisplay = ownName
	}
	if u != nil && u.ID != 0 {
		s.users[u.ID] = cachedUser{
			ID: u.ID, AccessHash: u.AccessHash, FirstName: u.FirstName,
			LastName: u.LastName, Username: u.Username, Phone: u.Phone, IsBot: u.Bot,
		}
	}
	if s.loopGen == gen {
		s.liveAPI = api
		s.status.Status = "connected"
		s.status.Identity = label
		s.status.QRPayload = ""
		s.status.LastError = ""
		s.status.Note = "Connected via MTProto (Read-Only)."
	}
	s.metaDirty = true
	s.mu.Unlock()
	s.saveMeta()
}

func (s *UserbotSource) recordUpdatesState(pts, qts, date int) {
	if pts <= 0 && qts <= 0 && date <= 0 {
		return
	}
	s.mu.Lock()
	if pts > s.lastPts {
		s.lastPts = pts
		s.metaDirty = true
	}
	if qts > s.lastQts {
		s.lastQts = qts
		s.metaDirty = true
	}
	if date > s.lastDate {
		s.lastDate = date
		s.metaDirty = true
	}
	s.mu.Unlock()
}

func (s *UserbotSource) advanceStateFromUpdates(updates tg.UpdatesClass) {
	var maxPts, date int
	check := func(u tg.UpdateClass) {
		switch up := u.(type) {
		case *tg.UpdateNewMessage:
			if up.Pts > maxPts {
				maxPts = up.Pts
			}
		case *tg.UpdateEditMessage:
			if up.Pts > maxPts {
				maxPts = up.Pts
			}
		case *tg.UpdateDeleteMessages:
			if up.Pts > maxPts {
				maxPts = up.Pts
			}
		}
	}
	switch u := updates.(type) {
	case *tg.Updates:
		date = u.Date
		for _, item := range u.Updates {
			check(item)
		}
	case *tg.UpdatesCombined:
		date = u.Date
		for _, item := range u.Updates {
			check(item)
		}
	case *tg.UpdateShort:
		date = u.Date
		check(u.Update)
	}
	s.recordUpdatesState(maxPts, 0, date)
}

// CatchUpOfflineUpdates performs paginated read-only updates.getDifference catch-up from saved pts/qts/date.
func (s *UserbotSource) CatchUpOfflineUpdates(ctx context.Context, api updatesCatchUpClient, savedPts, savedQts, savedDate int, cutoff time.Time) (recovered int, needFallback bool) {
	if api == nil || savedPts <= 0 || savedDate <= 0 {
		return 0, false
	}
	curPts, curQts, curDate := savedPts, savedQts, savedDate
	for page := 0; page < 25; page++ {
		if ctx.Err() != nil {
			return recovered, false
		}
		req := &tg.UpdatesGetDifferenceRequest{Pts: curPts, Qts: curQts, Date: curDate}
		req.SetPtsTotalLimit(1500)
		dCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		diffClass, err := api.UpdatesGetDifference(dCtx, req)
		cancel()
		if err != nil || diffClass == nil {
			break
		}

		switch diff := diffClass.(type) {
		case *tg.UpdatesDifferenceEmpty:
			s.recordUpdatesState(curPts, curQts, diff.Date)
			s.saveMeta()
			return recovered, false

		case *tg.UpdatesDifference:
			ent := tg.EntitiesFrom(diff.Users, diff.Chats)
			s.absorbEntities(ent)
			recovered += s.applyDifferenceItems(ctx, ent, diff.NewMessages, diff.OtherUpdates, cutoff)
			s.recordUpdatesState(diff.State.Pts, diff.State.Qts, diff.State.Date)
			s.saveMeta()
			return recovered, false

		case *tg.UpdatesDifferenceSlice:
			ent := tg.EntitiesFrom(diff.Users, diff.Chats)
			s.absorbEntities(ent)
			recovered += s.applyDifferenceItems(ctx, ent, diff.NewMessages, diff.OtherUpdates, cutoff)
			next := diff.IntermediateState
			s.recordUpdatesState(next.Pts, next.Qts, next.Date)
			s.saveMeta()
			if next.Pts <= curPts && next.Qts <= curQts && next.Date <= curDate {
				return recovered, false
			}
			curPts, curQts, curDate = next.Pts, next.Qts, next.Date

		case *tg.UpdatesDifferenceTooLong:
			s.recordUpdatesState(diff.Pts, curQts, int(time.Now().UTC().Unix()))
			if stNow, stErr := api.UpdatesGetState(ctx); stErr == nil && stNow != nil {
				s.recordUpdatesState(stNow.Pts, stNow.Qts, stNow.Date)
			}
			s.saveMeta()
			return recovered, true
		}
	}
	s.saveMeta()
	return recovered, false
}

func (s *UserbotSource) applyDifferenceItems(ctx context.Context, ent tg.Entities, newMsgs []tg.MessageClass, other []tg.UpdateClass, cutoff time.Time) int {
	applied := 0
	seen := make(map[int]bool, len(newMsgs))

	ordered := append([]tg.MessageClass(nil), newMsgs...)
	sort.SliceStable(ordered, func(i, j int) bool {
		mi, oki := ordered[i].(*tg.Message)
		mj, okj := ordered[j].(*tg.Message)
		return oki && okj && mi.ID < mj.ID
	})
	beforeCutoff := func(m tg.MessageClass) bool {
		if cutoff.IsZero() {
			return false
		}
		if tm, ok := m.(*tg.Message); ok && tm.Date > 0 {
			return time.Unix(int64(tm.Date), 0).UTC().Before(cutoff)
		}
		return false
	}

	for _, m := range ordered {
		if beforeCutoff(m) {
			continue
		}
		if tm, ok := m.(*tg.Message); ok {
			seen[tm.ID] = true
		}
		s.handleMTProtoMessage(ctx, ent, m, event.EventMessageCreated, true)
		applied++
	}
	for _, up := range other {
		switch u := up.(type) {
		case *tg.UpdateNewMessage:
			if tm, ok := u.Message.(*tg.Message); ok && seen[tm.ID] {
				continue
			}
			if beforeCutoff(u.Message) {
				continue
			}
			s.handleMTProtoMessage(ctx, ent, u.Message, event.EventMessageCreated, true)
			applied++
		case *tg.UpdateNewChannelMessage:
			if tm, ok := u.Message.(*tg.Message); ok && seen[tm.ID] {
				continue
			}
			if beforeCutoff(u.Message) {
				continue
			}
			s.handleMTProtoMessage(ctx, ent, u.Message, event.EventMessageCreated, true)
			applied++
		case *tg.UpdateEditMessage:
			s.handleMTProtoMessage(ctx, ent, u.Message, event.EventMessageEdited, true)
			applied++
		case *tg.UpdateEditChannelMessage:
			s.handleMTProtoMessage(ctx, ent, u.Message, event.EventMessageEdited, true)
			applied++
		case *tg.UpdateDeleteMessages:
			if len(u.Messages) > 0 {
				s.handleDeletedMessages(ctx, ent, 0, u.Messages)
				applied++
			}
		case *tg.UpdateDeleteChannelMessages:
			if len(u.Messages) > 0 {
				s.handleDeletedMessages(ctx, ent, u.ChannelID, u.Messages)
				applied++
			}
		}
	}
	return applied
}

func (s *UserbotSource) syncDialogsAndCatchUp(ctx context.Context, api *tg.Client, savedPts, savedQts, savedDate int) {
	if api == nil {
		return
	}
	dCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	res, err := api.MessagesGetDialogs(dCtx, &tg.MessagesGetDialogsRequest{OffsetPeer: &tg.InputPeerEmpty{}, Limit: 40})
	cancel()
	if err == nil && res != nil {
		users, chats := extractDialogsEntities(res)
		s.absorbEntities(tg.EntitiesFrom(users, chats))
	}

	s.mu.RLock()
	alreadySynced := s.initialSyncDone
	cfg := s.cfg
	s.mu.RUnlock()

	if !cfg.Enabled {
		s.saveMeta()
		return
	}
	var cutoff time.Time
	if maxDays := cfg.Filters.EffectiveHistorySyncMaxDays(); maxDays > 0 {
		cutoff = time.Now().UTC().Add(-time.Duration(maxDays) * 24 * time.Hour)
	}
	if alreadySynced && savedPts > 0 && savedDate > 0 {
		_, _ = s.CatchUpOfflineUpdates(ctx, api, savedPts, savedQts, savedDate, cutoff)
		return
	}
	if stNow, stErr := api.UpdatesGetState(ctx); stErr == nil && stNow != nil {
		s.recordUpdatesState(stNow.Pts, stNow.Qts, stNow.Date)
	}
	s.mu.Lock()
	s.initialSyncDone = true
	s.metaDirty = true
	s.mu.Unlock()
	s.saveMeta()
}

func (s *UserbotSource) absorbEntities(e tg.Entities) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, u := range e.Users {
		if u == nil || id == 0 {
			continue
		}
		prev := s.users[id]
		cu := cachedUser{
			ID: id, AccessHash: u.AccessHash,
			FirstName: firstStr(u.FirstName, prev.FirstName),
			LastName:  firstStr(u.LastName, prev.LastName),
			Username:  firstStr(u.Username, prev.Username),
			Phone:     firstStr(u.Phone, prev.Phone),
			IsBot:     u.Bot,
		}
		if cu.AccessHash == 0 {
			cu.AccessHash = prev.AccessHash
		}
		s.users[id] = cu
		s.metaDirty = true
	}
	for id, ch := range e.Chats {
		if ch != nil && id != 0 && strings.TrimSpace(ch.Title) != "" {
			s.groups[fmt.Sprintf("tg:-%d", id)] = strings.TrimSpace(ch.Title)
			s.metaDirty = true
		}
	}
	for id, ch := range e.Channels {
		if ch != nil && id != 0 && strings.TrimSpace(ch.Title) != "" {
			s.groups[fmt.Sprintf("tg:%d", botAPIChannelID(id))] = strings.TrimSpace(ch.Title)
			s.metaDirty = true
		}
	}
}

func (s *UserbotSource) handleMTProtoMessage(ctx context.Context, e tg.Entities, rawMsg tg.MessageClass, evType event.EventType, isHistory bool) {
	msg, ok := rawMsg.(*tg.Message)
	if !ok || msg == nil || msg.ID <= 0 {
		return
	}
	s.absorbEntities(e)

	s.mu.RLock()
	cfg := s.cfg
	emit := s.emit
	ownID := s.ownUserID
	ownDisplay := s.ownDisplay
	api := s.liveAPI
	s.mu.RUnlock()
	if !cfg.Enabled || emit == nil {
		return
	}

	var (
		chatKey      int64
		threadID     string
		isGroup      bool
		isNewsletter bool
		groupTitle   string
		peerUserID   int64
	)
	switch p := msg.PeerID.(type) {
	case *tg.PeerUser:
		if p.UserID == 0 || (ownID != 0 && p.UserID == ownID) {
			return
		}
		peerUserID = p.UserID
		chatKey = p.UserID
		threadID = fmt.Sprintf("tg:%d", chatKey)
	case *tg.PeerChat:
		if p.ChatID == 0 {
			return
		}
		chatKey = -p.ChatID
		threadID = fmt.Sprintf("tg:%d", chatKey)
		isGroup = true
		s.mu.RLock()
		groupTitle = s.groups[threadID]
		s.mu.RUnlock()
	case *tg.PeerChannel:
		if p.ChannelID == 0 {
			return
		}
		if ch, exists := e.Channels[p.ChannelID]; exists && ch != nil && ch.Broadcast && !ch.Megagroup && !ch.Gigagroup {
			isNewsletter = true
		}
		chatKey = botAPIChannelID(p.ChannelID)
		threadID = fmt.Sprintf("tg:%d", chatKey)
		isGroup = true
		s.mu.RLock()
		groupTitle = s.groups[threadID]
		s.mu.RUnlock()
	default:
		return
	}

	if allowed, _ := event.EvaluateFilter(event.ChannelTelegram, cfg.Filters, event.FilterCandidate{
		ThreadID:     threadID,
		IsGroup:      isGroup,
		IsNewsletter: isNewsletter,
		ChatTitle:    groupTitle,
	}); !allowed {
		return
	}

	voiceOnly := s.isVoiceOnly()
	atts, audioLoc := extractMTProtoMedia(msg.Media, voiceOnly)
	if strings.TrimSpace(msg.Message) == "" && len(atts) == 0 {
		return
	}
	hasVoice := false
	for _, a := range atts {
		if a.IsVoice {
			hasVoice = true
			break
		}
	}

	var senderUserID int64
	if msg.FromID != nil {
		if fu, ok := msg.FromID.(*tg.PeerUser); ok {
			senderUserID = fu.UserID
		}
	}
	if senderUserID == 0 {
		if msg.Out {
			senderUserID = ownID
		} else {
			senderUserID = peerUserID
		}
	}

	s.mu.RLock()
	senderUser := s.users[senderUserID]
	s.mu.RUnlock()
	senderName := senderUser.displayName()
	if msg.Out && senderName == "" {
		senderName = ownDisplay
	}

	dir := event.DirectionInbound
	if msg.Out || (ownID != 0 && senderUserID == ownID) {
		dir = event.DirectionOutbound
	}

	extMsgID := fmt.Sprintf("%d:%d", chatKey, msg.ID)
	targetID := ""
	tsSec := int64(msg.Date)
	if evType == event.EventMessageEdited {
		targetID = extMsgID
		if msg.EditDate > 0 {
			tsSec = int64(msg.EditDate)
		}
	}
	occ := time.Now().UTC()
	if tsSec > 0 {
		occ = time.Unix(tsSec, 0).UTC()
	}

	senderExtID := threadID
	if senderUserID != 0 {
		senderExtID = fmt.Sprintf("tg_user:%d", senderUserID)
	}

	ev := event.Event{
		ChannelType:     event.ChannelTelegram,
		ChannelID:       cfg.ID,
		EventType:       evType,
		MessageID:       extMsgID,
		TargetMessageID: targetID,
		ThreadID:        threadID,
		IsGroup:         isGroup,
		Subject:         groupTitle,
		Direction:       dir,
		SenderID:        senderExtID,
		SenderName:      senderName,
		BodyText:        msg.Message,
		OccurredAt:      event.FormatTimestamp(occ),
		IsVoice:         hasVoice,
		Attachments:     atts,
	}

	s.mu.RLock()
	dlFn := s.mediaDownloader
	s.mu.RUnlock()

	var audio *event.AudioPayload
	if audioLoc != nil && (dlFn != nil || api != nil) && evType == event.EventMessageCreated && s.needAudio != nil && s.needAudio() {
		maxB := int64(5 << 20)
		if s.audioMaxBytes != nil {
			if m := s.audioMaxBytes(); m > 0 {
				maxB = m
			}
		}
		var audioAtt event.Attachment
		for _, a := range atts {
			if a.Kind == "audio" {
				audioAtt = a
				break
			}
		}
		if (!voiceOnly || audioAtt.IsVoice) && audioAtt.SizeBytes <= maxB {
			dlCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
			var data []byte
			var dlErr error
			if dlFn != nil {
				data, dlErr = dlFn(dlCtx, audioLoc)
			} else {
				var buf bytes.Buffer
				_, dlErr = downloader.NewDownloader().Download(api, audioLoc).Stream(dlCtx, &buf)
				if dlErr == nil {
					data = buf.Bytes()
				}
			}
			cancel()
			if dlErr == nil && len(data) > 0 && int64(len(data)) <= maxB {
				audio = &event.AudioPayload{
					Data:            data,
					MimeType:        audioAtt.MimeType,
					FileName:        audioAtt.FileName,
					DurationSeconds: audioAtt.DurationSeconds,
					IsVoice:         audioAtt.IsVoice,
				}
			} else {
				for i := range data {
					data[i] = 0
				}
			}
		}
	}

	if err := emit(ctx, event.IncomingEvent{Event: ev, Audio: audio, IsHistorySync: isHistory}); err == nil {
		s.mu.Lock()
		s.msgThreads[msg.ID] = msgThreadRef{
			ChatKey:     chatKey,
			ThreadID:    threadID,
			IsGroup:     isGroup,
			GroupTitle:  groupTitle,
			UpdatedUnix: time.Now().UTC().Unix(),
		}
		s.metaDirty = true
		s.mu.Unlock()
	}
}

func (s *UserbotSource) handleDeletedMessages(ctx context.Context, e tg.Entities, channelID int64, ids []int) {
	s.absorbEntities(e)
	s.mu.RLock()
	cfg := s.cfg
	emit := s.emit
	s.mu.RUnlock()
	if !cfg.Enabled || emit == nil {
		return
	}
	now := event.FormatTimestamp(time.Now().UTC())
	for _, msgID := range ids {
		if msgID <= 0 {
			continue
		}
		var chatKey int64
		var threadID, groupTitle string
		var isGroup bool
		if channelID != 0 {
			chatKey = botAPIChannelID(channelID)
			threadID = fmt.Sprintf("tg:%d", chatKey)
			isGroup = true
			s.mu.RLock()
			groupTitle = s.groups[threadID]
			s.mu.RUnlock()
		} else {
			s.mu.RLock()
			ref, ok := s.msgThreads[msgID]
			s.mu.RUnlock()
			if !ok || ref.ThreadID == "" {
				continue
			}
			chatKey, threadID, isGroup, groupTitle = ref.ChatKey, ref.ThreadID, ref.IsGroup, ref.GroupTitle
		}
		if allowed, _ := event.EvaluateFilter(event.ChannelTelegram, cfg.Filters, event.FilterCandidate{
			ThreadID:  threadID,
			IsGroup:   isGroup,
			ChatTitle: groupTitle,
		}); !allowed {
			continue
		}
		targetID := fmt.Sprintf("%d:%d", chatKey, msgID)
		_ = emit(ctx, event.IncomingEvent{
			Event: event.Event{
				ChannelType:     event.ChannelTelegram,
				ChannelID:       cfg.ID,
				EventType:       event.EventMessageDeleted,
				MessageID:       fmt.Sprintf("del_%d_%d", chatKey, msgID),
				TargetMessageID: targetID,
				ThreadID:        threadID,
				IsGroup:         isGroup,
				Subject:         groupTitle,
				Direction:       event.DirectionInbound,
				SenderID:        threadID,
				OccurredAt:      now,
			},
		})
	}
}

func (s *UserbotSource) isVoiceOnly() bool {
	if s.voiceOnly == nil {
		return true
	}
	return s.voiceOnly()
}

func extractMTProtoMedia(media tg.MessageMediaClass, voiceOnly bool) ([]event.Attachment, tg.InputFileLocationClass) {
	if media == nil {
		return nil, nil
	}
	switch m := media.(type) {
	case *tg.MessageMediaPhoto:
		return []event.Attachment{{Kind: "image", MimeType: "image/jpeg"}}, nil
	case *tg.MessageMediaDocument:
		doc, ok := m.Document.(*tg.Document)
		if !ok || doc == nil {
			return nil, nil
		}
		mimeType := strings.TrimSpace(doc.MimeType)
		if mimeType == "" {
			mimeType = "application/octet-stream"
		}
		var fileName string
		var duration int
		isVoice := m.Voice
		isAudio := false
		isVideo := m.Video || m.Round
		isSticker := false
		for _, attr := range doc.Attributes {
			switch a := attr.(type) {
			case *tg.DocumentAttributeFilename:
				fileName = a.FileName
			case *tg.DocumentAttributeSticker:
				isSticker = true
			case *tg.DocumentAttributeAudio:
				duration = int(a.Duration)
				if a.Voice {
					isVoice = true
				} else {
					isAudio = true
				}
			case *tg.DocumentAttributeVideo:
				duration = int(a.Duration)
				isVideo = true
			}
		}
		kind := "document"
		switch {
		case isSticker:
			kind = "sticker"
		case isVoice || isAudio || strings.HasPrefix(strings.ToLower(mimeType), "audio/"):
			kind = "audio"
		case isVideo || strings.HasPrefix(strings.ToLower(mimeType), "video/"):
			kind = "video"
		case strings.HasPrefix(strings.ToLower(mimeType), "image/"):
			kind = "image"
		}
		att := event.Attachment{
			Kind:            kind,
			MimeType:        mimeType,
			FileName:        fileName,
			SizeBytes:       doc.Size,
			DurationSeconds: duration,
			IsVoice:         isVoice,
		}
		var loc tg.InputFileLocationClass
		if kind == "audio" && (!voiceOnly || isVoice) {
			loc = &tg.InputDocumentFileLocation{
				ID:            doc.ID,
				AccessHash:    doc.AccessHash,
				FileReference: doc.FileReference,
			}
		}
		return []event.Attachment{att}, loc
	}
	return nil, nil
}

func extractDialogsEntities(res tg.MessagesDialogsClass) ([]tg.UserClass, []tg.ChatClass) {
	switch d := res.(type) {
	case *tg.MessagesDialogs:
		return d.Users, d.Chats
	case *tg.MessagesDialogsSlice:
		return d.Users, d.Chats
	default:
		return nil, nil
	}
}

func botAPIChannelID(rawID int64) int64 {
	if rawID <= 0 {
		return rawID
	}
	if p, err := strconv.ParseInt(fmt.Sprintf("-100%d", rawID), 10, 64); err == nil {
		return p
	}
	return -rawID
}

func firstStr(a, b string) string {
	if strings.TrimSpace(a) != "" {
		return strings.TrimSpace(a)
	}
	return strings.TrimSpace(b)
}

func normalizePhone(raw string) (string, error) {
	var b strings.Builder
	for _, r := range raw {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	d := b.String()
	if len(d) < 8 || len(d) > 16 {
		return "", errors.New("telegram_userbot: provide full international phone number (e.g. +5511999990000)")
	}
	return "+" + d, nil
}

func normalizeAuthCode(raw string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(raw) {
		if (r >= '0' && r <= '9') || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') {
			b.WriteRune(r)
		}
	}
	return b.String()
}
