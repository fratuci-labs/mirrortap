package imap

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/event"
	"github.com/fratuci-labs/mirrortap/internal/storage"
)

// Options configures a passive IMAP source.
type Options struct {
	Cursors       storage.CursorStore
	NeedAudio     func() bool
	VoiceOnly     func() bool
	AudioMaxBytes func() int64
}

// Source implements strictly read-only IMAP4rev1 polling using EXAMINE + BODY.PEEK[].
// It never calls SELECT, STORE, APPEND, EXPUNGE, or marks messages \Seen.
type Source struct {
	mu            sync.RWMutex
	pollMu        sync.Mutex
	cfg           config.ChannelConfig
	cursors       storage.CursorStore
	needAudio     func() bool
	voiceOnly     func() bool
	audioMaxBytes func() int64
	emit          event.EventSink
	status        event.SourceStatus

	cachedSentRaw  string
	cachedSentDisp string
	cachedSentAt   time.Time

	baseCtx context.Context
	stopCh  chan struct{}
	wg      sync.WaitGroup
}

// New creates a passive IMAP email source.
func New(cfg config.ChannelConfig, opts Options) (*Source, error) {
	cfg.Driver = config.DriverIMAP
	if err := config.ValidateChannel(&cfg); err != nil {
		return nil, err
	}
	return &Source{
		cfg:           cfg,
		cursors:       opts.Cursors,
		needAudio:     opts.NeedAudio,
		voiceOnly:     opts.VoiceOnly,
		audioMaxBytes: opts.AudioMaxBytes,
		status: event.SourceStatus{
			ChannelID:   cfg.ID,
			Label:       cfg.Label,
			Driver:      config.DriverIMAP,
			ChannelType: event.ChannelEmail,
			Enabled:     cfg.Enabled,
			Status:      "disconnected",
		},
	}, nil
}

func (s *Source) ID() string     { return s.cfg.ID }
func (s *Source) Driver() string { return config.DriverIMAP }

func (s *Source) Status() event.SourceStatus {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := s.status
	st.ChannelID = s.cfg.ID
	st.Label = s.cfg.Label
	st.Enabled = s.cfg.Enabled
	if !s.cfg.Enabled {
		st.Status = "paused"
	}
	return st
}

func (s *Source) Start(ctx context.Context, emit event.EventSink) error {
	s.mu.Lock()
	s.emit = emit
	s.baseCtx = ctx
	if s.stopCh != nil {
		s.mu.Unlock()
		return nil
	}
	cfg := s.cfg
	stopCh := make(chan struct{})
	s.stopCh = stopCh
	s.mu.Unlock()

	if !cfg.Enabled || strings.TrimSpace(cfg.Credentials.IMAPHost) == "" {
		return nil
	}

	interval := time.Duration(cfg.Credentials.PollIntervalSec) * time.Second
	if interval < 5*time.Second {
		interval = 30 * time.Second
	}

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		runCycle := func() {
			pCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
			defer cancel()
			_, _, err := s.PollOnce(pCtx)
			s.mu.Lock()
			if err != nil {
				s.status.Status = "error"
				s.status.LastError = err.Error()
			} else {
				s.status.Status = "connected"
				s.status.Identity = s.cfg.Credentials.IMAPUsername
				s.status.LastError = ""
				s.status.UpdatedAt = event.FormatTimestamp(time.Now().UTC())
			}
			s.mu.Unlock()
		}
		// Seed initial cursor immediately on startup when history sync is disabled.
		if cfg.Filters.EffectiveHistorySyncMaxDays() < 0 {
			runCycle()
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-stopCh:
				return
			case <-ticker.C:
				runCycle()
			}
		}
	}()
	return nil
}

func (s *Source) Stop(_ context.Context) error {
	s.mu.Lock()
	stopCh := s.stopCh
	s.stopCh = nil
	s.mu.Unlock()
	if stopCh != nil {
		close(stopCh)
	}
	s.wg.Wait()
	return nil
}

func (s *Source) UpdateConfig(cfg config.ChannelConfig) error {
	cfg.Driver = config.DriverIMAP
	if err := config.ValidateChannel(&cfg); err != nil {
		return err
	}
	s.mu.Lock()
	s.cfg = cfg
	s.cachedSentRaw = ""
	s.cachedSentDisp = ""
	s.cachedSentAt = time.Time{}
	emit := s.emit
	baseCtx := s.baseCtx
	s.mu.Unlock()

	if emit != nil && baseCtx != nil {
		_ = s.Stop(context.Background())
		_ = s.Start(baseCtx, emit)
	}
	return nil
}

// TestConnection verifies credentials and mailbox access via read-only LIST + EXAMINE.
func (s *Source) TestConnection(ctx context.Context) (string, error) {
	s.mu.RLock()
	cfg := s.cfg
	s.mu.RUnlock()

	cli, err := dialIMAP(ctx, cfg.Credentials)
	if err != nil {
		return "", err
	}
	defer cli.close()
	if err := cli.authenticate(cfg.Credentials); err != nil {
		return "", err
	}
	folders := resolveEffectiveFolders(cli, cfg.Filters)
	var parts []string
	for _, f := range folders {
		st, exErr := cli.examine(f.rawName)
		if exErr != nil {
			if f.autoDiscovered {
				continue
			}
			return "", exErr
		}
		label := f.displayName
		if f.autoDiscovered {
			label += " [RFC 6154 \\Sent]"
		}
		parts = append(parts, fmt.Sprintf("%s (%d msgs)", label, st.Exists))
	}
	_ = cli.logout()
	return "IMAP read-only EXAMINE OK: " + strings.Join(parts, ", "), nil
}

// PollOnce scans configured folders (plus RFC 6154 auto-discovered \Sent) using EXAMINE + BODY.PEEK[].
func (s *Source) PollOnce(ctx context.Context) (accepted int, filtered int, err error) {
	s.pollMu.Lock()
	defer s.pollMu.Unlock()

	s.mu.RLock()
	cfg := s.cfg
	emit := s.emit
	s.mu.RUnlock()

	if !cfg.Enabled || emit == nil || strings.TrimSpace(cfg.Credentials.IMAPHost) == "" {
		return 0, 0, nil
	}

	cli, err := dialIMAP(ctx, cfg.Credentials)
	if err != nil {
		return 0, 0, err
	}
	defer cli.close()
	if err := cli.authenticate(cfg.Credentials); err != nil {
		return 0, 0, err
	}
	defer func() { _ = cli.logout() }()

	folders := s.resolvePollFolders(cli, cfg.Filters)
	maxDays := cfg.Filters.EffectiveHistorySyncMaxDays()

	for _, f := range folders {
		st, exErr := cli.examine(f.rawName)
		if exErr != nil {
			if f.autoDiscovered {
				continue
			}
			return accepted, filtered, exErr
		}

		scope := "imap:" + f.rawName
		var lastValidity, lastUID uint64
		hasCursor := false
		if s.cursors != nil {
			if cur, cErr := s.cursors.GetCursor(cfg.ID, scope); cErr == nil && cur != "" {
				if parts := strings.SplitN(cur, ":", 2); len(parts) == 2 {
					lastValidity, _ = strconv.ParseUint(parts[0], 10, 64)
					lastUID, _ = strconv.ParseUint(parts[1], 10, 64)
					hasCursor = lastValidity > 0
				}
			}
		}
		isInitialSync := !hasCursor || lastValidity != st.UIDValidity
		if isInitialSync {
			lastUID = 0
		}

		// History sync protection: when maxDays < 0 (default), seed cursor at current mailbox top without downloading history.
		if isInitialSync && maxDays < 0 {
			var seedUID uint64
			if st.UIDNext > 1 {
				seedUID = st.UIDNext - 1
			} else if st.Exists > 0 {
				if existing, sErr := cli.uidSearchSince(0); sErr == nil {
					for _, u := range existing {
						if u > seedUID {
							seedUID = u
						}
					}
				}
			}
			if s.cursors != nil {
				_ = s.cursors.SetCursor(cfg.ID, scope, fmt.Sprintf("%d:%d", st.UIDValidity, seedUID))
			}
			continue
		}

		var uids []uint64
		var cutoff time.Time
		if isInitialSync && maxDays > 0 {
			cutoff = time.Now().UTC().AddDate(0, 0, -maxDays)
			uids, err = cli.uidSearchSinceDate(cutoff)
			if err != nil {
				uids, err = cli.uidSearchSince(0)
			}
		} else {
			uids, err = cli.uidSearchSince(lastUID)
		}
		if err != nil {
			return accepted, filtered, err
		}
		sort.Slice(uids, func(i, j int) bool { return uids[i] < uids[j] })

		if isInitialSync && cfg.Filters.HistorySyncMaxMessages > 0 && len(uids) > cfg.Filters.HistorySyncMaxMessages {
			skippedMax := uids[len(uids)-cfg.Filters.HistorySyncMaxMessages-1]
			if s.cursors != nil && skippedMax > lastUID {
				_ = s.cursors.SetCursor(cfg.ID, scope, fmt.Sprintf("%d:%d", st.UIDValidity, skippedMax))
			}
			uids = uids[len(uids)-cfg.Filters.HistorySyncMaxMessages:]
		}

		for _, uid := range uids {
			if uid <= lastUID {
				continue
			}
			rawRFC822, fErr := cli.uidFetchPeek(uid)
			if fErr != nil {
				if errors.Is(fErr, errOversized) {
					filtered++
					if s.cursors != nil {
						_ = s.cursors.SetCursor(cfg.ID, scope, fmt.Sprintf("%d:%d", st.UIDValidity, uid))
					}
					continue
				}
				return accepted, filtered, fErr
			}

			acc, iErr := s.ingestRaw(ctx, cfg, emit, rawRFC822, fmt.Sprintf("%s:%d:%d", f.rawName, st.UIDValidity, uid), f.role, cutoff, isInitialSync)
			if iErr != nil {
				return accepted, filtered, iErr
			}
			if acc {
				accepted++
			} else {
				filtered++
			}
			if s.cursors != nil {
				_ = s.cursors.SetCursor(cfg.ID, scope, fmt.Sprintf("%d:%d", st.UIDValidity, uid))
			}
		}
	}
	return accepted, filtered, nil
}

func (s *Source) ingestRaw(
	ctx context.Context,
	cfg config.ChannelConfig,
	emit event.EventSink,
	raw []byte,
	fallbackUID string,
	folderRole string,
	cutoff time.Time,
	isInitialSync bool,
) (bool, error) {
	parsed, err := ParseRFC5322(raw)
	if err != nil {
		return false, err
	}
	if !cutoff.IsZero() && !parsed.Date.IsZero() && parsed.Date.Before(cutoff) {
		return false, nil
	}

	ownEmail := strings.ToLower(strings.TrimSpace(cfg.Credentials.IMAPUsername))
	isOutbound := folderRole == "sent" || isInternalSender(parsed.SenderAddress, ownEmail, cfg.Filters.InternalSenders)
	if !isOutbound && cfg.Filters.ShouldAutoFilterSpam() && (parsed.IsServerSpam || parsed.IsBulkOrAuto) {
		return false, nil
	}

	msgID := parsed.MessageID
	if msgID == "" {
		if fallbackUID != "" {
			msgID = fallbackUID
		} else {
			sum := sha256.Sum256(raw)
			msgID = "mail_" + hex.EncodeToString(sum[:12])
		}
	}
	threadID := strings.TrimSpace(parsed.ThreadID)
	if threadID == "" {
		threadID = msgID
	}

	if allowed, _ := event.EvaluateFilter(event.ChannelEmail, cfg.Filters, event.FilterCandidate{
		ThreadID:           threadID,
		SenderAddress:      parsed.SenderAddress,
		RecipientAddresses: parsed.RecipientAddresses,
		IsOutbound:         isOutbound,
		Subject:            parsed.Subject,
	}); !allowed {
		return false, nil
	}

	dir := event.DirectionInbound
	if isOutbound {
		dir = event.DirectionOutbound
	}

	ev := event.Event{
		ChannelType: event.ChannelEmail,
		ChannelID:   cfg.ID,
		EventType:   event.EventMessageCreated,
		MessageID:   msgID,
		ThreadID:    threadID,
		IsGroup:     false,
		Subject:     parsed.Subject,
		Direction:   dir,
		SenderID:    parsed.SenderAddress,
		SenderName:  parsed.SenderName,
		BodyText:    parsed.CleanBody,
		OccurredAt:  event.FormatTimestamp(parsed.Date),
		Attachments: parsed.Attachments,
	}

	var audio *event.AudioPayload
	// Email attachments are file uploads (not native protocol PTT voice notes); never emit binary audio when VoiceOnly is active.
	if !s.isVoiceOnly() && s.needAudio != nil && s.needAudio() {
		maxBytes := int64(5 << 20)
		if s.audioMaxBytes != nil {
			if m := s.audioMaxBytes(); m > 0 {
				maxBytes = m
			}
		}
		for i, att := range parsed.Attachments {
			if (att.Kind == "audio" || strings.HasPrefix(strings.ToLower(att.MimeType), "audio/")) && i < len(parsed.AttachmentPayloads) {
				payload := parsed.AttachmentPayloads[i]
				if len(payload) > 0 && int64(len(payload)) <= maxBytes {
					cp := append([]byte(nil), payload...)
					audio = &event.AudioPayload{
						Data:     cp,
						MimeType: att.MimeType,
						FileName: att.FileName,
					}
					break
				}
			}
		}
	}
	for i := range parsed.AttachmentPayloads {
		for j := range parsed.AttachmentPayloads[i] {
			parsed.AttachmentPayloads[i][j] = 0
		}
		parsed.AttachmentPayloads[i] = nil
	}

	if err := emit(ctx, event.IncomingEvent{Event: ev, Audio: audio, IsHistorySync: isInitialSync}); err != nil {
		return false, err
	}
	return true, nil
}

type resolvedFolder struct {
	rawName        string
	displayName    string
	role           string
	autoDiscovered bool
}

var knownSentNames = []string{
	"[gmail]/sent mail", "[gmail]/e-mails enviados", "[gmail]/emails enviados",
	"[gmail]/enviados", "[google mail]/sent mail",
	"sent", "inbox.sent", "sent items", "sent messages", "enviados", "itens enviados",
}

var knownSpamTrashNames = []string{
	"spam", "[gmail]/spam", "junk", "junk e-mail", "junk email",
	"trash", "[gmail]/trash", "lixeira", "[gmail]/lixeira", "deleted items",
}

func isKnownSentName(name string) bool {
	dec := strings.ToLower(strings.TrimSpace(DecodeModifiedUTF7(name)))
	for _, c := range knownSentNames {
		if dec == c {
			return true
		}
	}
	return false
}

func isExcludedFolder(name string, f event.FilterConfig, attrs []string) bool {
	dec := strings.ToLower(strings.TrimSpace(DecodeModifiedUTF7(name)))
	for _, ex := range f.ExcludedFolders {
		if dec == strings.ToLower(strings.TrimSpace(DecodeModifiedUTF7(ex))) {
			return true
		}
	}
	if f.ShouldAutoFilterSpam() {
		for _, a := range attrs {
			if strings.EqualFold(a, `\Junk`) || strings.EqualFold(a, `\Trash`) {
				return true
			}
		}
		for _, c := range knownSpamTrashNames {
			if dec == c {
				return true
			}
		}
	}
	return false
}

func discoverSentMailbox(listed []listedMailbox) (rawName, displayName string, ok bool) {
	// 1. RFC 6154 SPECIAL-USE \Sent attribute
	for _, mb := range listed {
		if mb.hasAttr(`\Noselect`) || mb.hasAttr(`\NonExistent`) {
			continue
		}
		if mb.hasAttr(`\Sent`) {
			return mb.rawName, mb.displayName, true
		}
	}
	// 2. Canonical fallback names
	for _, cand := range knownSentNames {
		for _, mb := range listed {
			if mb.hasAttr(`\Noselect`) || mb.hasAttr(`\NonExistent`) {
				continue
			}
			if strings.EqualFold(strings.TrimSpace(mb.displayName), cand) {
				return mb.rawName, mb.displayName, true
			}
		}
	}
	return "", "", false
}

func resolveEffectiveFolders(cli *client, f event.FilterConfig) []resolvedFolder {
	base := f.Folders
	if len(base) == 0 {
		base = []string{"INBOX"}
	}
	var listed []listedMailbox
	attrsByKey := make(map[string][]string)
	if cli != nil && (f.ShouldAutoIncludeSent() || f.ShouldAutoFilterSpam()) {
		if l, err := cli.listMailboxes(); err == nil {
			listed = l
			for _, mb := range listed {
				attrsByKey[strings.ToLower(mb.displayName)] = mb.attrs
				attrsByKey[strings.ToLower(mb.rawName)] = mb.attrs
			}
		}
	}

	var out []resolvedFolder
	seen := make(map[string]bool)
	hasSent := false
	for _, raw := range base {
		clean := strings.TrimSpace(raw)
		if clean == "" {
			continue
		}
		disp := DecodeModifiedUTF7(clean)
		key := strings.ToLower(disp)
		if seen[key] || isExcludedFolder(clean, f, attrsByKey[key]) {
			continue
		}
		seen[key] = true
		role := "custom"
		if strings.EqualFold(clean, "INBOX") {
			role = "inbox"
		} else if isKnownSentName(clean) {
			role = "sent"
			hasSent = true
		}
		out = append(out, resolvedFolder{rawName: clean, displayName: disp, role: role})
	}
	if len(out) == 0 {
		out = append(out, resolvedFolder{rawName: "INBOX", displayName: "INBOX", role: "inbox"})
		seen["inbox"] = true
	}
	if f.ShouldAutoIncludeSent() && !hasSent && len(listed) > 0 {
		if sentRaw, sentDisp, ok := discoverSentMailbox(listed); ok {
			key := strings.ToLower(sentDisp)
			if !seen[key] {
				out = append(out, resolvedFolder{
					rawName:        sentRaw,
					displayName:    sentDisp,
					role:           "sent",
					autoDiscovered: true,
				})
			}
		}
	}
	return out
}

func (s *Source) resolvePollFolders(cli *client, f event.FilterConfig) []resolvedFolder {
	if !f.ShouldAutoIncludeSent() {
		return resolveEffectiveFolders(nil, f)
	}
	s.mu.RLock()
	cachedRaw, cachedDisp, checkedAt := s.cachedSentRaw, s.cachedSentDisp, s.cachedSentAt
	s.mu.RUnlock()

	if !checkedAt.IsZero() && time.Since(checkedAt) < 30*time.Minute {
		out := resolveEffectiveFolders(nil, f)
		if cachedRaw != "" {
			already := false
			for _, rf := range out {
				if strings.EqualFold(rf.rawName, cachedRaw) {
					already = true
					break
				}
			}
			if !already {
				out = append(out, resolvedFolder{rawName: cachedRaw, displayName: cachedDisp, role: "sent", autoDiscovered: true})
			}
		}
		return out
	}

	out := resolveEffectiveFolders(cli, f)
	s.mu.Lock()
	s.cachedSentAt = time.Now()
	for _, rf := range out {
		if rf.autoDiscovered {
			s.cachedSentRaw = rf.rawName
			s.cachedSentDisp = rf.displayName
		}
	}
	s.mu.Unlock()
	return out
}

func (s *Source) isVoiceOnly() bool {
	if s.voiceOnly == nil {
		return true
	}
	return s.voiceOnly()
}

func isInternalSender(addr, ownEmail string, patterns []string) bool {
	clean := strings.ToLower(strings.TrimSpace(addr))
	if clean == "" {
		return false
	}
	if ownEmail != "" && clean == ownEmail {
		return true
	}
	for _, pat := range patterns {
		if event.MatchEmailPattern(clean, pat) {
			return true
		}
	}
	return false
}
