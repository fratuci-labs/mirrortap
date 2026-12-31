package imap

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/fratuci-labs/mirrortap/internal/config"
)

// MailboxStatus describes a read-only IMAP EXAMINE snapshot.
type MailboxStatus struct {
	Folder         string `json:"folder"`
	DisplayName    string `json:"display_name,omitempty"`
	Role           string `json:"role,omitempty"` // inbox | sent | custom
	AutoDiscovered bool   `json:"auto_discovered,omitempty"`
	Exists         int    `json:"exists"`
	UIDValidity    uint64 `json:"uid_validity"`
	UIDNext        uint64 `json:"uid_next,omitempty"`
}

// client is a strictly read-only pure-Go IMAP4rev1 client (EXAMINE + BODY.PEEK[] only; never SELECT).
type client struct {
	conn   net.Conn
	br     *bufio.Reader
	tagSeq int
}

var (
	reExists      = regexp.MustCompile(`^\*\s+(\d+)\s+EXISTS`)
	reUIDValidity = regexp.MustCompile(`(?i)UIDVALIDITY\s+(\d+)`)
	reUIDNext     = regexp.MustCompile(`(?i)UIDNEXT\s+(\d+)`)
	reLiteral     = regexp.MustCompile(`\{(\d+)\}\r?\n$`)
	errOversized  = errors.New("imap: message exceeds 35 MiB read limit")
)

func dialIMAP(ctx context.Context, creds config.ChannelCredentials) (*client, error) {
	host := strings.TrimSpace(creds.IMAPHost)
	if host == "" {
		return nil, errors.New("imap: host is required")
	}
	useTLS := creds.ShouldUseIMAPTLS()
	port := creds.IMAPPort
	if port <= 0 {
		if useTLS {
			port = 993
		} else {
			port = 143
		}
	}
	addr := net.JoinHostPort(host, strconv.Itoa(port))
	dialer := &net.Dialer{Timeout: 10 * time.Second}

	var conn net.Conn
	var err error
	if useTLS {
		tlsDialer := &tls.Dialer{
			NetDialer: dialer,
			Config:    &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12},
		}
		conn, err = tlsDialer.DialContext(ctx, "tcp", addr)
	} else {
		conn, err = dialer.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return nil, err
	}
	_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
	c := &client{conn: conn, br: bufio.NewReaderSize(conn, 64*1024)}
	line, err := c.br.ReadString('\n')
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if !strings.HasPrefix(line, "* OK") && !strings.HasPrefix(line, "* PREAUTH") {
		_ = conn.Close()
		return nil, fmt.Errorf("imap: unexpected greeting: %s", strings.TrimSpace(line))
	}
	return c, nil
}

func (c *client) close() {
	if c.conn != nil {
		_ = c.conn.Close()
	}
}

func (c *client) nextTag() string {
	c.tagSeq++
	return fmt.Sprintf("A%04d", c.tagSeq)
}

func (c *client) refreshDeadline() {
	if c.conn != nil {
		_ = c.conn.SetDeadline(time.Now().Add(30 * time.Second))
	}
}

func quoteIMAP(s string) string {
	clean := strings.Map(func(r rune) rune {
		if r == '\r' || r == '\n' || r == 0 {
			return -1
		}
		return r
	}, s)
	escaped := strings.ReplaceAll(clean, `\`, `\\`)
	escaped = strings.ReplaceAll(escaped, `"`, `\"`)
	return `"` + escaped + `"`
}

func (c *client) authenticate(creds config.ChannelCredentials) error {
	if tok := strings.TrimSpace(creds.IMAPOAuthToken); tok != "" {
		return c.authenticateXOAUTH2(creds.IMAPUsername, tok)
	}
	pass := NormalizeAppPassword(creds.IMAPHost, creds.IMAPPassword)
	return c.login(creds.IMAPUsername, pass)
}

func (c *client) login(user, pass string) error {
	c.refreshDeadline()
	tag := c.nextTag()
	if _, err := c.conn.Write([]byte(fmt.Sprintf("%s LOGIN %s %s\r\n", tag, quoteIMAP(user), quoteIMAP(pass)))); err != nil {
		return err
	}
	_, err := c.readUntilTagged(tag)
	return err
}

func (c *client) authenticateXOAUTH2(user, accessToken string) error {
	stripCtrl := func(s string) string {
		return strings.Map(func(r rune) rune {
			if r == '\r' || r == '\n' || r == 0 || r == 1 {
				return -1
			}
			return r
		}, strings.TrimSpace(s))
	}
	u, tok := stripCtrl(user), stripCtrl(accessToken)
	if u == "" || tok == "" {
		return errors.New("imap: username and oauth token required for XOAUTH2")
	}
	encoded := base64.StdEncoding.EncodeToString([]byte(fmt.Sprintf("user=%s\x01auth=Bearer %s\x01\x01", u, tok)))
	c.refreshDeadline()
	tag := c.nextTag()
	if _, err := c.conn.Write([]byte(fmt.Sprintf("%s AUTHENTICATE XOAUTH2 %s\r\n", tag, encoded))); err != nil {
		return err
	}
	for {
		line, err := c.br.ReadString('\n')
		if err != nil {
			return err
		}
		if strings.HasPrefix(line, "+ ") || strings.TrimSpace(line) == "+" {
			_, _ = c.conn.Write([]byte("\r\n"))
			continue
		}
		if strings.HasPrefix(line, tag+" ") {
			rest := strings.TrimSpace(strings.TrimPrefix(line, tag+" "))
			if !strings.HasPrefix(strings.ToUpper(rest), "OK") {
				return fmt.Errorf("imap xoauth2 failed: %s", rest)
			}
			return nil
		}
	}
}

// examine opens a mailbox in strictly READ-ONLY mode (never SELECT, never alters \Seen).
func (c *client) examine(folder string) (MailboxStatus, error) {
	c.refreshDeadline()
	tag := c.nextTag()
	if _, err := c.conn.Write([]byte(fmt.Sprintf("%s EXAMINE %s\r\n", tag, quoteIMAP(folder)))); err != nil {
		return MailboxStatus{}, err
	}
	lines, err := c.readUntilTagged(tag)
	if err != nil {
		return MailboxStatus{}, err
	}
	st := MailboxStatus{Folder: folder, DisplayName: DecodeModifiedUTF7(folder)}
	for _, ln := range lines {
		if m := reExists.FindStringSubmatch(ln); len(m) == 2 {
			st.Exists, _ = strconv.Atoi(m[1])
		}
		if m := reUIDValidity.FindStringSubmatch(ln); len(m) == 2 {
			st.UIDValidity, _ = strconv.ParseUint(m[1], 10, 64)
		}
		if m := reUIDNext.FindStringSubmatch(ln); len(m) == 2 {
			st.UIDNext, _ = strconv.ParseUint(m[1], 10, 64)
		}
	}
	if st.UIDValidity == 0 {
		st.UIDValidity = 1
	}
	return st, nil
}

func (c *client) uidSearchSinceDate(since time.Time) ([]uint64, error) {
	c.refreshDeadline()
	tag := c.nextTag()
	months := [...]string{"Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"}
	u := since.UTC()
	dateToken := fmt.Sprintf("%02d-%s-%04d", u.Day(), months[int(u.Month())-1], u.Year())
	if _, err := c.conn.Write([]byte(fmt.Sprintf("%s UID SEARCH SINCE %s\r\n", tag, dateToken))); err != nil {
		return nil, err
	}
	return c.readSearchUIDs(tag, 0)
}

func (c *client) uidSearchSince(lastUID uint64) ([]uint64, error) {
	c.refreshDeadline()
	tag := c.nextTag()
	cmd := tag + " UID SEARCH ALL\r\n"
	if lastUID > 0 {
		cmd = fmt.Sprintf("%s UID SEARCH UID %d:*\r\n", tag, lastUID+1)
	}
	if _, err := c.conn.Write([]byte(cmd)); err != nil {
		return nil, err
	}
	return c.readSearchUIDs(tag, lastUID)
}

func (c *client) readSearchUIDs(tag string, minExclusive uint64) ([]uint64, error) {
	lines, err := c.readUntilTagged(tag)
	if err != nil {
		return nil, err
	}
	var uids []uint64
	for _, ln := range lines {
		if strings.HasPrefix(strings.ToUpper(ln), "* SEARCH") {
			for _, f := range strings.Fields(ln)[2:] {
				if u, pErr := strconv.ParseUint(f, 10, 64); pErr == nil && u > minExclusive {
					uids = append(uids, u)
				}
			}
		}
	}
	return uids, nil
}

// uidFetchPeek fetches raw RFC 5322 bytes using BODY.PEEK[] so \Seen is never touched.
func (c *client) uidFetchPeek(uid uint64) ([]byte, error) {
	c.refreshDeadline()
	tag := c.nextTag()
	if _, err := c.conn.Write([]byte(fmt.Sprintf("%s UID FETCH %d (UID BODY.PEEK[])\r\n", tag, uid))); err != nil {
		return nil, err
	}
	var literal []byte
	var oversized error
	for {
		line, err := c.br.ReadString('\n')
		if err != nil {
			return nil, err
		}
		if m := reLiteral.FindStringSubmatch(line); len(m) == 2 {
			n, _ := strconv.Atoi(m[1])
			if n > 0 && n <= 35<<20 {
				buf := make([]byte, n)
				if _, err := io.ReadFull(c.br, buf); err != nil {
					return nil, err
				}
				literal = buf
			} else if n > 35<<20 {
				if _, err := io.CopyN(io.Discard, c.br, int64(n)); err != nil {
					return nil, err
				}
				oversized = fmt.Errorf("%w: UID %d (%d bytes)", errOversized, uid, n)
			}
			continue
		}
		if strings.HasPrefix(line, tag+" ") {
			rest := strings.TrimSpace(strings.TrimPrefix(line, tag+" "))
			if !strings.HasPrefix(strings.ToUpper(rest), "OK") {
				return nil, fmt.Errorf("imap fetch failed: %s", rest)
			}
			break
		}
	}
	if oversized != nil {
		return nil, oversized
	}
	if len(literal) == 0 {
		return nil, fmt.Errorf("imap: empty body for UID %d", uid)
	}
	return literal, nil
}

type listedMailbox struct {
	rawName     string
	displayName string
	attrs       []string
}

func (m listedMailbox) hasAttr(target string) bool {
	for _, a := range m.attrs {
		if strings.EqualFold(a, target) {
			return true
		}
	}
	return false
}

// listMailboxes issues read-only LIST "" "*" to discover RFC 6154 SPECIAL-USE (\Sent, \Junk, \Trash).
func (c *client) listMailboxes() ([]listedMailbox, error) {
	c.refreshDeadline()
	tag := c.nextTag()
	if _, err := c.conn.Write([]byte(tag + " LIST \"\" \"*\"\r\n")); err != nil {
		return nil, err
	}
	var out []listedMailbox
	for {
		line, err := c.br.ReadString('\n')
		if err != nil {
			return out, err
		}
		if strings.HasPrefix(line, tag+" ") {
			rest := strings.TrimSpace(strings.TrimPrefix(line, tag+" "))
			if !strings.HasPrefix(strings.ToUpper(rest), "OK") {
				return out, fmt.Errorf("imap list failed: %s", rest)
			}
			return out, nil
		}
		if m := reLiteral.FindStringSubmatch(line); len(m) == 2 {
			n, _ := strconv.Atoi(m[1])
			if n >= 0 && n <= 8192 {
				lit := make([]byte, n)
				if _, rErr := io.ReadFull(c.br, lit); rErr != nil {
					return out, rErr
				}
				tail, _ := c.br.ReadString('\n')
				prefix := strings.TrimRight(line[:len(line)-len(m[0])], " \t")
				if attrs, _, ok := parseListAttrs(prefix); ok {
					raw := strings.TrimSpace(string(lit) + strings.TrimSpace(tail))
					if raw != "" {
						out = append(out, listedMailbox{rawName: raw, displayName: DecodeModifiedUTF7(raw), attrs: attrs})
					}
				}
				continue
			}
		}
		if mb, ok := parseListLine(strings.TrimSpace(line)); ok {
			out = append(out, mb)
		}
	}
}

func (c *client) logout() error {
	c.refreshDeadline()
	tag := c.nextTag()
	if _, err := c.conn.Write([]byte(tag + " LOGOUT\r\n")); err != nil {
		return err
	}
	_, _ = c.readUntilTagged(tag)
	return nil
}

func (c *client) readUntilTagged(tag string) ([]string, error) {
	var lines []string
	for {
		line, err := c.br.ReadString('\n')
		if err != nil {
			return lines, err
		}
		if strings.HasPrefix(line, tag+" ") {
			rest := strings.TrimSpace(strings.TrimPrefix(line, tag+" "))
			if !strings.HasPrefix(strings.ToUpper(rest), "OK") {
				return lines, fmt.Errorf("imap error: %s", rest)
			}
			return lines, nil
		}
		lines = append(lines, strings.TrimSpace(line))
	}
}

func parseListAttrs(line string) ([]string, string, bool) {
	if !strings.HasPrefix(strings.ToUpper(line), "* LIST") {
		return nil, "", false
	}
	openIdx := strings.IndexByte(line, '(')
	closeIdx := strings.IndexByte(line, ')')
	if openIdx < 0 || closeIdx < openIdx {
		return nil, "", false
	}
	return strings.Fields(line[openIdx+1 : closeIdx]), strings.TrimSpace(line[closeIdx+1:]), true
}

func consumeToken(s string) (string, string) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", ""
	}
	if s[0] == '"' {
		var b strings.Builder
		escaped := false
		for i := 1; i < len(s); i++ {
			ch := s[i]
			if escaped {
				b.WriteByte(ch)
				escaped = false
				continue
			}
			if ch == '\\' {
				escaped = true
				continue
			}
			if ch == '"' {
				return b.String(), strings.TrimSpace(s[i+1:])
			}
			b.WriteByte(ch)
		}
		return b.String(), ""
	}
	sp := strings.IndexAny(s, " \t")
	if sp < 0 {
		return s, ""
	}
	return s[:sp], strings.TrimSpace(s[sp+1:])
}

func parseListLine(line string) (listedMailbox, bool) {
	attrs, rest, ok := parseListAttrs(line)
	if !ok {
		return listedMailbox{}, false
	}
	_, afterDelim := consumeToken(rest)
	rawName, _ := consumeToken(afterDelim)
	if rawName == "" {
		return listedMailbox{}, false
	}
	return listedMailbox{
		rawName:     rawName,
		displayName: DecodeModifiedUTF7(rawName),
		attrs:       attrs,
	}, true
}

var imapUTF7Enc = base64.NewEncoding("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+,")

// DecodeModifiedUTF7 decodes IMAP Modified UTF-7 folder names (RFC 3501 §5.1.3) in pure Go.
func DecodeModifiedUTF7(s string) string {
	if !strings.ContainsRune(s, '&') {
		return s
	}
	var out strings.Builder
	out.Grow(len(s))
	for i := 0; i < len(s); {
		if s[i] != '&' {
			out.WriteByte(s[i])
			i++
			continue
		}
		end := strings.IndexByte(s[i+1:], '-')
		if end < 0 {
			out.WriteString(s[i:])
			break
		}
		chunk := s[i+1 : i+1+end]
		i += end + 2
		if chunk == "" {
			out.WriteByte('&')
			continue
		}
		padded := chunk
		if rem := len(padded) % 4; rem != 0 {
			padded += strings.Repeat("=", 4-rem)
		}
		rawBytes, err := imapUTF7Enc.DecodeString(padded)
		if err != nil || len(rawBytes)%2 != 0 {
			out.WriteByte('&')
			out.WriteString(chunk)
			out.WriteByte('-')
			continue
		}
		u16 := make([]uint16, len(rawBytes)/2)
		for j := range u16 {
			u16[j] = uint16(rawBytes[j*2])<<8 | uint16(rawBytes[j*2+1])
		}
		for _, r := range utf16.Decode(u16) {
			out.WriteRune(r)
		}
	}
	return out.String()
}

var groupedAppPassRe = regexp.MustCompile(`^[A-Za-z0-9]{4}(?:\s+[A-Za-z0-9]{4}){3}$`)

// NormalizeAppPassword removes display grouping spaces from 16-char app passwords (e.g. Gmail/Zoho).
func NormalizeAppPassword(host, pass string) string {
	trimmed := strings.TrimSpace(pass)
	if trimmed == "" || strings.Contains(trimmed, "•") {
		return pass
	}
	if groupedAppPassRe.MatchString(trimmed) {
		return strings.Join(strings.Fields(trimmed), "")
	}
	return pass
}
