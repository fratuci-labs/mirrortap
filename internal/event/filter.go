package event

import (
	"strings"
	"unicode"
)

// HistorySyncDisabledSentinel disables historical message backfill (realtime-only capture).
const HistorySyncDisabledSentinel = -1

// FilterConfig defines per-channel passive capture filters, including independent selection
// of direct (1:1) messages vs. all or specific selected groups.
type FilterConfig struct {
	IgnoreStatusBroadcast  *bool    `json:"ignore_status_broadcast,omitempty" yaml:"ignore_status_broadcast,omitempty"`
	IgnoreNewsletters      *bool    `json:"ignore_newsletters,omitempty" yaml:"ignore_newsletters,omitempty"`
	CaptureDirect          *bool    `json:"capture_direct,omitempty" yaml:"capture_direct,omitempty"`
	CaptureGroups          *bool    `json:"capture_groups,omitempty" yaml:"capture_groups,omitempty"`
	AllowedGroups          []string `json:"allowed_groups,omitempty" yaml:"allowed_groups,omitempty"`
	IgnoreGroups           *bool    `json:"ignore_groups,omitempty" yaml:"ignore_groups,omitempty"` // legacy alias for capture_groups=false
	AllowChats             []string `json:"allow_chats,omitempty" yaml:"allow_chats,omitempty"`
	BlockChats             []string `json:"block_chats,omitempty" yaml:"block_chats,omitempty"`
	HistorySyncMaxDays     *int     `json:"history_sync_max_days,omitempty" yaml:"history_sync_max_days,omitempty"`
	HistorySyncMaxMessages int      `json:"history_sync_max_messages,omitempty" yaml:"history_sync_max_messages,omitempty"`

	// Email/IMAP specific filters
	Folders         []string `json:"folders,omitempty" yaml:"folders,omitempty"`
	ExcludedFolders []string `json:"excluded_folders,omitempty" yaml:"excluded_folders,omitempty"`
	AutoIncludeSent *bool    `json:"auto_include_sent,omitempty" yaml:"auto_include_sent,omitempty"`
	AutoFilterSpam  *bool    `json:"auto_filter_spam,omitempty" yaml:"auto_filter_spam,omitempty"`
	AllowSenders    []string `json:"allow_senders,omitempty" yaml:"allow_senders,omitempty"`
	BlockSenders    []string `json:"block_senders,omitempty" yaml:"block_senders,omitempty"`
	SubjectKeywords []string `json:"subject_keywords,omitempty" yaml:"subject_keywords,omitempty"`
	InternalSenders []string `json:"internal_senders,omitempty" yaml:"internal_senders,omitempty"`
}

// BoolPtr returns a pointer to b.
func BoolPtr(b bool) *bool { return &b }

// IntPtr returns a pointer to v.
func IntPtr(v int) *int { return &v }

// ShouldIgnoreStatusBroadcast defaults to true.
func (f FilterConfig) ShouldIgnoreStatusBroadcast() bool {
	return f.IgnoreStatusBroadcast == nil || *f.IgnoreStatusBroadcast
}

// ShouldIgnoreNewsletters defaults to true.
func (f FilterConfig) ShouldIgnoreNewsletters() bool {
	return f.IgnoreNewsletters == nil || *f.IgnoreNewsletters
}

// ShouldCaptureDirect defaults to true.
func (f FilterConfig) ShouldCaptureDirect() bool {
	return f.CaptureDirect == nil || *f.CaptureDirect
}

// ShouldCaptureGroups returns true unless capture_groups=false or ignore_groups=true.
func (f FilterConfig) ShouldCaptureGroups() bool {
	if f.IgnoreGroups != nil && *f.IgnoreGroups {
		return false
	}
	if f.CaptureGroups != nil {
		return *f.CaptureGroups
	}
	return true
}

// ShouldIgnoreGroups is the inverse of ShouldCaptureGroups.
func (f FilterConfig) ShouldIgnoreGroups() bool {
	return !f.ShouldCaptureGroups()
}

// EffectiveHistorySyncMaxDays defaults to -1 (disabled, realtime only).
func (f FilterConfig) EffectiveHistorySyncMaxDays() int {
	if f.HistorySyncMaxDays == nil {
		return HistorySyncDisabledSentinel
	}
	return *f.HistorySyncMaxDays
}

// ShouldAutoIncludeSent defaults to true for IMAP channels.
func (f FilterConfig) ShouldAutoIncludeSent() bool {
	return f.AutoIncludeSent == nil || *f.AutoIncludeSent
}

// ShouldAutoFilterSpam defaults to true for IMAP channels.
func (f FilterConfig) ShouldAutoFilterSpam() bool {
	return f.AutoFilterSpam == nil || *f.AutoFilterSpam
}

// DefaultFilterConfig returns recommended defaults for a channel type.
func DefaultFilterConfig(chType ChannelType) FilterConfig {
	fc := FilterConfig{
		IgnoreStatusBroadcast: BoolPtr(true),
		IgnoreNewsletters:     BoolPtr(true),
		CaptureDirect:         BoolPtr(true),
		CaptureGroups:         BoolPtr(true),
		HistorySyncMaxDays:    IntPtr(HistorySyncDisabledSentinel),
	}
	if chType == ChannelEmail {
		fc.Folders = []string{"INBOX"}
		fc.AutoIncludeSent = BoolPtr(true)
		fc.AutoFilterSpam = BoolPtr(true)
		fc.BlockSenders = []string{"noreply@", "no-reply@", "mailer-daemon@"}
	}
	return fc
}

// FilterCandidate describes a message under evaluation against FilterConfig.
type FilterCandidate struct {
	ThreadID           string
	IsGroup            bool
	IsNewsletter       bool
	ChatTitle          string
	SenderAddress      string
	RecipientAddresses []string
	IsOutbound         bool
	Subject            string
}

// EvaluateFilter deterministically decides whether a candidate message is accepted or dropped.
func EvaluateFilter(chType ChannelType, f FilterConfig, cand FilterCandidate) (allowed bool, reason string) {
	tid := strings.TrimSpace(cand.ThreadID)
	lowTID := strings.ToLower(tid)

	if f.ShouldIgnoreStatusBroadcast() {
		if lowTID == "status@broadcast" || strings.HasSuffix(lowTID, "@broadcast") {
			return false, "status_broadcast_ignored"
		}
	}

	if f.ShouldIgnoreNewsletters() {
		if cand.IsNewsletter || strings.HasSuffix(lowTID, "@newsletter") {
			return false, "newsletter_ignored"
		}
	}

	// Explicit chat blocklist applies to all channel types.
	normTID := NormalizeChatKey(lowTID)
	normTitle := FoldAccentsLower(strings.TrimSpace(cand.ChatTitle))
	for _, blk := range f.BlockChats {
		if matchChatRule(lowTID, normTID, normTitle, blk) {
			return false, "chat_blocked"
		}
	}

	// Email-specific filtering rules.
	if chType == ChannelEmail {
		sender := strings.ToLower(strings.TrimSpace(cand.SenderAddress))
		for _, blk := range f.BlockSenders {
			if MatchEmailPattern(sender, blk) {
				return false, "email_sender_blocked"
			}
		}
		if len(f.AllowSenders) > 0 {
			matched := false
			for _, alw := range f.AllowSenders {
				if MatchEmailPattern(sender, alw) {
					matched = true
					break
				}
				if cand.IsOutbound {
					for _, rcpt := range cand.RecipientAddresses {
						if MatchEmailPattern(strings.ToLower(strings.TrimSpace(rcpt)), alw) {
							matched = true
							break
						}
					}
					if matched {
						break
					}
				}
			}
			if !matched {
				return false, "email_sender_not_allowed"
			}
		}
		if len(f.SubjectKeywords) > 0 {
			subjNorm := FoldAccentsLower(cand.Subject)
			matchedKw := false
			for _, kw := range f.SubjectKeywords {
				kwNorm := FoldAccentsLower(strings.TrimSpace(kw))
				if kwNorm != "" && strings.Contains(subjNorm, kwNorm) {
					matchedKw = true
					break
				}
			}
			if !matchedKw {
				return false, "email_subject_mismatch"
			}
		}
		if len(f.AllowChats) > 0 {
			matched := false
			for _, alw := range f.AllowChats {
				if matchChatRule(lowTID, normTID, normTitle, alw) {
					matched = true
					break
				}
			}
			if !matched {
				return false, "chat_not_in_allowlist"
			}
		}
		return true, "allowed"
	}

	// Group vs. Direct (1:1) routing rules.
	isGroup := cand.IsGroup || strings.HasSuffix(lowTID, "@g.us")
	if isGroup {
		if !f.ShouldCaptureGroups() {
			return false, "groups_ignored"
		}
		// If AllowedGroups is populated, only selected groups are forwarded (direct 1:1 rules stay independent).
		if len(f.AllowedGroups) > 0 {
			matched := false
			for _, grp := range f.AllowedGroups {
				if matchChatRule(lowTID, normTID, normTitle, grp) {
					matched = true
					break
				}
			}
			if !matched {
				return false, "group_not_selected"
			}
		}
	} else {
		if !f.ShouldCaptureDirect() {
			return false, "direct_chats_disabled"
		}
	}

	// Optional global chat allowlist (applies across both direct and groups if set).
	if len(f.AllowChats) > 0 {
		matched := false
		for _, alw := range f.AllowChats {
			if matchChatRule(lowTID, normTID, normTitle, alw) {
				matched = true
				break
			}
		}
		if !matched {
			return false, "chat_not_in_allowlist"
		}
	}

	return true, "allowed"
}

func matchChatRule(lowTID, normTID, normTitle, rule string) bool {
	r := strings.ToLower(strings.TrimSpace(rule))
	if r == "" {
		return false
	}
	if lowTID == r || normTID == NormalizeChatKey(r) {
		return true
	}
	if normTitle != "" && normTitle == FoldAccentsLower(strings.TrimSpace(rule)) {
		return true
	}
	return false
}

// NormalizeChatKey strips common channel prefixes/suffixes so allow/block rules match cleanly.
func NormalizeChatKey(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	s = strings.TrimPrefix(s, "tg:")
	s = strings.TrimPrefix(s, "dc:")
	s = strings.TrimPrefix(s, "sl:")
	s = strings.TrimSuffix(s, "@g.us")
	s = strings.TrimSuffix(s, "@s.whatsapp.net")
	s = strings.TrimSuffix(s, "@lid")
	return s
}

// MatchEmailPattern checks exact address, "@domain", "prefix@", bare "domain", or substring patterns.
func MatchEmailPattern(addrLower, pattern string) bool {
	p := strings.ToLower(strings.TrimSpace(pattern))
	if p == "" || addrLower == "" {
		return false
	}
	if addrLower == p {
		return true
	}
	if strings.HasPrefix(p, "@") && strings.HasSuffix(addrLower, p) {
		return true
	}
	if strings.HasSuffix(p, "@") && strings.HasPrefix(addrLower, p) {
		return true
	}
	if !strings.Contains(p, "@") && strings.HasSuffix(addrLower, "@"+p) {
		return true
	}
	return strings.Contains(addrLower, p)
}

var accentFoldMap = map[rune]rune{
	'á': 'a', 'à': 'a', 'â': 'a', 'ã': 'a', 'ä': 'a',
	'é': 'e', 'è': 'e', 'ê': 'e', 'ë': 'e',
	'í': 'i', 'ì': 'i', 'î': 'i', 'ï': 'i',
	'ó': 'o', 'ò': 'o', 'ô': 'o', 'õ': 'o', 'ö': 'o',
	'ú': 'u', 'ù': 'u', 'û': 'u', 'ü': 'u',
	'ç': 'c', 'ñ': 'n',
}

// FoldAccentsLower lowercases and folds common Latin diacritics.
func FoldAccentsLower(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		lr := unicode.ToLower(r)
		if rep, ok := accentFoldMap[lr]; ok {
			lr = rep
		}
		b.WriteRune(lr)
	}
	return b.String()
}
