package redact

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/event"
)

// RuleNames lists the built-in pure-regex rule groups in execution order.
var RuleNames = []string{
	"pem_private_key",
	"url_credentials",
	"auth_header",
	"jwt",
	"cloud_api_keys",
	"env_secrets",
	"password_kv",
	"otp_codes",
}

type compiledRule struct {
	name        string
	re          *regexp.Regexp
	replaceFn   func(match string, submatches []int, src string, placeholder string) string
	replacement string
}

// Redactor masks passwords, API keys, tokens, private keys, and custom secrets using pure Go RE2 regex.
type Redactor struct {
	enabled     bool
	replacement string
	rules       []compiledRule
}

// Result summarizes what was redacted in a text string.
type Result struct {
	Text         string
	Redacted     bool
	MatchedRules []string
}

// New compiles a Redactor from RedactionConfig.
func New(cfg config.RedactionConfig) (*Redactor, error) {
	rep := strings.TrimSpace(cfg.Replacement)
	if rep == "" {
		rep = "[REDACTED:{{rule}}]"
	}
	r := &Redactor{
		enabled:     cfg.IsEnabled(),
		replacement: rep,
	}
	if !r.enabled {
		return r, nil
	}

	disabled := make(map[string]bool, len(cfg.DisabledRules))
	for _, d := range cfg.DisabledRules {
		disabled[strings.ToLower(strings.TrimSpace(d))] = true
	}

	addFull := func(name, pattern string) {
		if disabled[name] {
			return
		}
		r.rules = append(r.rules, compiledRule{
			name: name,
			re:   regexp.MustCompile(pattern),
		})
	}
	addGroupReplace := func(name, pattern string, groupIdx int) {
		if disabled[name] {
			return
		}
		r.rules = append(r.rules, compiledRule{
			name: name,
			re:   regexp.MustCompile(pattern),
			replaceFn: func(_ string, idx []int, src string, placeholder string) string {
				if len(idx) <= groupIdx*2+1 || idx[groupIdx*2] < 0 {
					return placeholder
				}
				fullStart, fullEnd := idx[0], idx[1]
				gStart, gEnd := idx[groupIdx*2], idx[groupIdx*2+1]
				return src[fullStart:gStart] + placeholder + src[gEnd:fullEnd]
			},
		})
	}

	// 1. PEM private keys (multi-line blocks and truncated headers).
	addFull("pem_private_key", `(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----`)
	addFull("pem_private_key", `-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[A-Za-z0-9+/=\s]{16,}`)

	// 2. Embedded credentials in URLs: scheme://user:password@host (masks password group only).
	addGroupReplace("url_credentials", `(?i)\b[a-z][a-z0-9+.\-]{1,15}://[^/\s:@]*:([^\s/@]+)@[^\s]+`, 1)

	// 3. HTTP Authorization headers & Bearer/Basic tokens.
	addGroupReplace("auth_header", `(?i)\bauthorization\s*[:=]\s*(?:bearer|basic|token|apikey|api-key)\s+([A-Za-z0-9._~+/=\-]{6,})`, 1)
	addGroupReplace("auth_header", `(?i)\bBearer\s+([A-Za-z0-9._~+/=\-]{16,})`, 1)

	// 4. JSON Web Tokens (JWT).
	addFull("jwt", `\beyJ[A-Za-z0-9_\-]{10,}\.eyJ[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}\b`)

	// 5. Well-known cloud, LLM, VCS, messaging, and SaaS API keys / tokens / webhook secrets.
	addFull("cloud_api_keys", `\b(?:AKIA|ASIA|ABIA|ACCA)[0-9A-Z]{16}\b`)
	addFull("cloud_api_keys", `\bAIza[0-9A-Za-z_\-]{35}\b`)
	addFull("cloud_api_keys", `\b(?:sk-(?:proj-|ant-|live-|test-)?|sk_live_|sk_test_|rk_live_|rk_test_|pk_live_|whsec_)[A-Za-z0-9_\-]{16,}\b`)
	addFull("cloud_api_keys", `\bgsk_[A-Za-z0-9]{20,}\b`)
	addFull("cloud_api_keys", `\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{30,}\b`)
	addFull("cloud_api_keys", `\bgithub_pat_[A-Za-z0-9_]{22,}\b`)
	addFull("cloud_api_keys", `\bglpat-[A-Za-z0-9_\-]{20,}\b`)
	addFull("cloud_api_keys", `\bxox[baprs]-[0-9A-Za-z\-]{10,}\b`)
	addFull("cloud_api_keys", `\bxapp-[0-9]-[A-Za-z0-9\-]{10,}\b`)
	addFull("cloud_api_keys", `https://hooks\.slack\.com/services/[A-Za-z0-9/_-]{16,}`)
	addFull("cloud_api_keys", `https://(?:ptb\.|canary\.)?discord(?:app)?\.com/api/webhooks/[0-9]+/[A-Za-z0-9_\-]+`)
	addFull("cloud_api_keys", `\b[MN][A-Za-z0-9]{23,25}\.[A-Za-z0-9_\-]{6}\.[A-Za-z0-9_\-]{27,}\b`)
	addFull("cloud_api_keys", `\b[0-9]{8,10}:[A-Za-z0-9_\-]{35}\b`)
	addFull("cloud_api_keys", `\bSG\.[A-Za-z0-9_\-]{20,}\.[A-Za-z0-9_\-]{30,}\b`)
	addFull("cloud_api_keys", `\b(?:npm_[A-Za-z0-9]{36}|pypi-[A-Za-z0-9_\-]{40,})\b`)
	addGroupReplace("cloud_api_keys", `(?i)\b(?:AccountKey|SharedAccessKey|SharedAccessSignature)\s*=\s*([^;\s"']+)`, 1)

	// 6. .env-style secret assignments (UPPERCASE_KEY=value).
	addGroupReplace("env_secrets", `(?m)^[ \t]*(?:export[ \t]+)?[A-Z0-9_]*(?:PASSWORD|PASSWD|PASS|SECRET|TOKEN|API_KEY|APIKEY|ACCESS_KEY|PRIVATE_KEY|AUTH_KEY|CLIENT_SECRET|SIGNING_KEY)[A-Z0-9_]*[ \t]*=[ \t]*["']?([^\s"'#]+)["']?`, 1)

	// 7. Contextual key/value passwords & credentials in Portuguese and English prose / JSON / YAML.
	addGroupReplace("password_kv", `(?i)(?:"?(?:senha(?:\s+de\s+app|\s+do\s+\w+|\s+da\s+\w+|\s+wi-?fi)?|password|passwd|pwd|passphrase|passcode|pin|segredo|secret|api[_\-\s]?key|apikey|access[_\-\s]?token|refresh[_\-\s]?token|auth[_\-\s]?token|bot[_\-\s]?token|app[_\-\s]?token|client[_\-\s]?secret|private[_\-\s]?key|master[_\-\s]?key|chave\s+(?:privada|secreta|de\s+api|api)|token(?:\s+de\s+acesso|\s+api)?|smtp[_\-\s]?pass|imap[_\-\s]?pass|db[_\-\s]?pass(?:word)?)"?\s*(?:[:=]|(?:\s+(?:é|eh|e|is|igual\s+a)\s*:?))\s*)(?:"([^"\r\n]{3,})"|'([^'\r\n]{3,})'|([^\s,;'"\)\]\}<>]{3,}))`, 0)
	// Replace custom handler for password_kv so whichever capture group (2, 3, or 4) matched gets masked while keeping the label!
	if !disabled["password_kv"] && len(r.rules) > 0 {
		r.rules[len(r.rules)-1].replaceFn = func(_ string, idx []int, src string, placeholder string) string {
			fullStart, fullEnd := idx[0], idx[1]
			for _, grp := range []int{2, 3, 4} {
				if len(idx) > grp*2+1 && idx[grp*2] >= 0 && idx[grp*2+1] > idx[grp*2] {
					val := src[idx[grp*2]:idx[grp*2+1]]
					// Skip already-redacted markers to keep idempotency clean.
					if strings.HasPrefix(val, "[REDACTED") {
						return src[fullStart:fullEnd]
					}
					return src[fullStart:idx[grp*2]] + placeholder + src[idx[grp*2+1]:fullEnd]
				}
			}
			return placeholder
		}
	}

	// 8. Optional contextual OTP / 2FA codes (opt-in via enable_otp_rule=true).
	if cfg.EnableOTPRule && !disabled["otp_codes"] {
		addGroupReplace("otp_codes", `(?i)\b(?:c[oó]digo(?:\s+de\s+(?:verifica[çc][ãa]o|seguran[çc]a|acesso|confirma[çc][ãa]o))?|verification\s+code|security\s+code|otp|2fa(?:\s+code)?|mfa(?:\s+code)?)\s*(?:[:=\-]|(?:é|eh|is)\s*:?)\s*([0-9]{4,8}(?:-[0-9]{3,4})?)\b`, 1)
	}

	// 9. User-defined custom regex rules.
	for i, cr := range cfg.CustomRules {
		pat := strings.TrimSpace(cr.Pattern)
		if pat == "" {
			continue
		}
		compiled, err := regexp.Compile(pat)
		if err != nil {
			return nil, fmt.Errorf("redact: compile custom rule %q: %w", cr.Name, err)
		}
		name := strings.TrimSpace(cr.Name)
		if name == "" {
			name = fmt.Sprintf("custom_%d", i+1)
		}
		r.rules = append(r.rules, compiledRule{
			name:        name,
			re:          compiled,
			replacement: strings.TrimSpace(cr.Replacement),
		})
	}

	return r, nil
}

// Enabled reports whether redaction is active.
func (r *Redactor) Enabled() bool {
	return r != nil && r.enabled
}

// RedactText applies all active regex rules to s and returns the masked text and matched rule names.
func (r *Redactor) RedactText(s string) Result {
	if r == nil || !r.enabled || s == "" {
		return Result{Text: s}
	}
	cur := s
	seen := make(map[string]bool)
	var matched []string

	for _, rule := range r.rules {
		placeholder := rule.replacement
		if placeholder == "" {
			placeholder = strings.ReplaceAll(r.replacement, "{{rule}}", rule.name)
		}
		if rule.replaceFn == nil {
			next := rule.re.ReplaceAllString(cur, placeholder)
			if next != cur {
				cur = next
				if !seen[rule.name] {
					seen[rule.name] = true
					matched = append(matched, rule.name)
				}
			}
			continue
		}
		allIdx := rule.re.FindAllStringSubmatchIndex(cur, -1)
		if len(allIdx) == 0 {
			continue
		}
		var b strings.Builder
		b.Grow(len(cur))
		last := 0
		changed := false
		for _, idx := range allIdx {
			b.WriteString(cur[last:idx[0]])
			repStr := rule.replaceFn(cur[idx[0]:idx[1]], idx, cur, placeholder)
			if repStr != cur[idx[0]:idx[1]] {
				changed = true
			}
			b.WriteString(repStr)
			last = idx[1]
		}
		b.WriteString(cur[last:])
		if changed {
			cur = b.String()
			if !seen[rule.name] {
				seen[rule.name] = true
				matched = append(matched, rule.name)
			}
		}
	}

	return Result{
		Text:         cur,
		Redacted:     len(matched) > 0,
		MatchedRules: matched,
	}
}

// RedactEvent applies regex secret redaction to user-text fields (BodyText, Transcript, Subject).
func (r *Redactor) RedactEvent(evt *event.Event) bool {
	if r == nil || !r.enabled || evt == nil {
		return false
	}
	any := false
	if res := r.RedactText(evt.BodyText); res.Redacted {
		evt.BodyText = res.Text
		any = true
	}
	if res := r.RedactText(evt.Transcript); res.Redacted {
		evt.Transcript = res.Text
		any = true
	}
	if res := r.RedactText(evt.Subject); res.Redacted {
		evt.Subject = res.Text
		any = true
	}
	return any
}
