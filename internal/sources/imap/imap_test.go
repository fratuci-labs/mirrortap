package imap

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/fratuci-labs/mirrortap/internal/config"
	"github.com/fratuci-labs/mirrortap/internal/event"
	"github.com/fratuci-labs/mirrortap/internal/storage"
)

func TestDecodeModifiedUTF7AndRFC2047(t *testing.T) {
	if got := DecodeModifiedUTF7("Itens &AOk-nviados &- Cia"); got != "Itens énviados & Cia" {
		t.Fatalf("unexpected utf7 decode: %q", got)
	}

	raw := "From: =?ISO-8859-1?Q?Jo=E3o_Silva?= <joao@example.org>\r\n" +
		"To: support@company.example\r\n" +
		"Subject: =?UTF-8?B?UmVzdW1vIGRhIGNvbnRhIC0gQ29uZmlybWHDp8Ojbw==?=\r\n" +
		"Message-ID: <msg1@example.org>\r\n" +
		"Date: Thu, 31 Dec 2026 12:00:00 +0000\r\n" +
		"Content-Type: text/plain; charset=utf-8\r\n\r\n" +
		"Olá equipe!\r\n\r\nEm 30/12/2026 escreveu:\r\n> histórico citado\r\n"

	parsed, err := ParseRFC5322([]byte(raw))
	if err != nil {
		t.Fatalf("ParseRFC5322: %v", err)
	}
	if parsed.SenderName != "João Silva" || parsed.SenderAddress != "joao@example.org" {
		t.Fatalf("unexpected sender: %q <%s>", parsed.SenderName, parsed.SenderAddress)
	}
	if parsed.Subject != "Resumo da conta - Confirmação" {
		t.Fatalf("unexpected subject: %q", parsed.Subject)
	}
	if parsed.CleanBody != "Olá equipe!" {
		t.Fatalf("expected quoted history stripped, got %q", parsed.CleanBody)
	}
}

func TestIMAPReadOnlyExamineSentDiscoveryAndHistorySyncProtection(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	var cmdsMu sync.Mutex
	var seenCommands []string
	var activeFolder string

	sampleInbox := "From: Alice <alice@client.org>\r\n" +
		"To: team@example.com\r\n" +
		"Subject: Voice message\r\n" +
		"Message-ID: <in-102@client.org>\r\n" +
		"Date: Thu, 31 Dec 2026 12:00:00 +0000\r\n" +
		"MIME-Version: 1.0\r\n" +
		"Content-Type: multipart/mixed; boundary=b1\r\n\r\n" +
		"--b1\r\nContent-Type: text/plain; charset=utf-8\r\n\r\nSegue áudio\r\n" +
		"--b1\r\nContent-Type: audio/ogg\r\nContent-Disposition: attachment; filename=\"note.ogg\"\r\nContent-Transfer-Encoding: base64\r\n\r\nT2dnUw==\r\n" +
		"--b1--\r\n"

	sampleSent := "From: Team <team@example.com>\r\n" +
		"To: Alice <alice@client.org>\r\n" +
		"Subject: Re: Voice message\r\n" +
		"Message-ID: <out-202@example.com>\r\n" +
		"In-Reply-To: <in-102@client.org>\r\n" +
		"Date: Thu, 31 Dec 2026 12:05:00 +0000\r\n" +
		"Content-Type: text/plain; charset=utf-8\r\n\r\nRecebido!\r\n"

	var secondPoll atomicBool

	go func() {
		for {
			conn, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_, _ = c.Write([]byte("* OK Mock IMAP Ready\r\n"))
				r := bufio.NewReader(c)
				for {
					line, rErr := r.ReadString('\n')
					if rErr != nil {
						return
					}
					line = strings.TrimSpace(line)
					parts := strings.SplitN(line, " ", 2)
					if len(parts) < 2 {
						continue
					}
					tag, rest := parts[0], parts[1]
					upper := strings.ToUpper(rest)
					cmdsMu.Lock()
					seenCommands = append(seenCommands, upper)
					cmdsMu.Unlock()

					switch {
					case strings.HasPrefix(upper, "LOGIN "):
						_, _ = c.Write([]byte(tag + " OK LOGIN completed\r\n"))
					case strings.HasPrefix(upper, "LIST "):
						_, _ = c.Write([]byte("* LIST (\\HasNoChildren) \"/\" \"INBOX\"\r\n"))
						_, _ = c.Write([]byte("* LIST (\\HasNoChildren \\Sent) \"/\" \"[Gmail]/Sent Mail\"\r\n"))
						_, _ = c.Write([]byte("* LIST (\\HasNoChildren \\Junk) \"/\" \"[Gmail]/Spam\"\r\n"))
						_, _ = c.Write([]byte(tag + " OK LIST completed\r\n"))
					case strings.HasPrefix(upper, "EXAMINE "):
						activeFolder = strings.Trim(strings.TrimPrefix(rest, "EXAMINE "), "\"")
						if strings.EqualFold(activeFolder, "INBOX") {
							_, _ = c.Write([]byte("* 101 EXISTS\r\n* OK [UIDVALIDITY 77]\r\n* OK [UIDNEXT 102]\r\n" + tag + " OK [READ-ONLY] EXAMINE completed\r\n"))
						} else {
							_, _ = c.Write([]byte("* 201 EXISTS\r\n* OK [UIDVALIDITY 88]\r\n* OK [UIDNEXT 202]\r\n" + tag + " OK [READ-ONLY] EXAMINE completed\r\n"))
						}
					case strings.HasPrefix(upper, "UID SEARCH "):
						if secondPoll.Get() {
							if strings.EqualFold(activeFolder, "INBOX") {
								_, _ = c.Write([]byte("* SEARCH 102\r\n" + tag + " OK SEARCH completed\r\n"))
							} else {
								_, _ = c.Write([]byte("* SEARCH 202\r\n" + tag + " OK SEARCH completed\r\n"))
							}
						} else {
							_, _ = c.Write([]byte("* SEARCH 100 101\r\n" + tag + " OK SEARCH completed\r\n"))
						}
					case strings.HasPrefix(upper, "UID FETCH 102 "):
						_, _ = c.Write([]byte(fmt.Sprintf("* 102 FETCH (UID 102 BODY[] {%d}\r\n%s)\r\n%s OK FETCH completed\r\n", len(sampleInbox), sampleInbox, tag)))
					case strings.HasPrefix(upper, "UID FETCH 202 "):
						_, _ = c.Write([]byte(fmt.Sprintf("* 202 FETCH (UID 202 BODY[] {%d}\r\n%s)\r\n%s OK FETCH completed\r\n", len(sampleSent), sampleSent, tag)))
					case strings.HasPrefix(upper, "LOGOUT"):
						_, _ = c.Write([]byte("* BYE\r\n" + tag + " OK LOGOUT\r\n"))
						return
					default:
						_, _ = c.Write([]byte(tag + " NO unsupported\r\n"))
					}
				}
			}(conn)
		}
	}()

	host, portStr, _ := net.SplitHostPort(ln.Addr().String())
	port, _ := strconv.Atoi(portStr)

	st, err := storage.Open(filepath.Join(t.TempDir(), "imap.sqlite"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer st.Close()

	cfg := config.ChannelConfig{
		ID:      "ch_mail",
		Driver:  config.DriverIMAP,
		Enabled: true,
		Filters: event.DefaultFilterConfig(event.ChannelEmail), // history_sync_max_days = -1
		Credentials: config.ChannelCredentials{
			IMAPHost:     host,
			IMAPPort:     port,
			IMAPTLS:      event.BoolPtr(false),
			IMAPUsername: "team@example.com",
			IMAPPassword: "abcd efgh ijkl mnop",
		},
	}

	src, err := New(cfg, Options{
		Cursors:   st,
		NeedAudio: func() bool { return true },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	var emitted []event.IncomingEvent
	src.emit = func(_ context.Context, inc event.IncomingEvent) error {
		emitted = append(emitted, inc)
		return nil
	}

	// 1st poll: history sync disabled (-1) -> must seed cursors to UIDNEXT-1 (101 / 201) and emit 0 historical messages!
	acc, _, err := src.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("PollOnce #1: %v", err)
	}
	if acc != 0 || len(emitted) != 0 {
		t.Fatalf("expected 0 historical messages on initial seed, got acc=%d emitted=%d", acc, len(emitted))
	}

	// 2nd poll: new messages arrive in INBOX (102, inbound + audio) and auto-discovered \Sent (202, outbound)
	secondPoll.Set(true)
	acc, _, err = src.PollOnce(context.Background())
	if err != nil {
		t.Fatalf("PollOnce #2: %v", err)
	}
	if acc != 2 || len(emitted) != 2 {
		t.Fatalf("expected 2 new messages (inbound + outbound), got acc=%d emitted=%d", acc, len(emitted))
	}

	if emitted[0].Event.Direction != event.DirectionInbound || emitted[0].Audio != nil || len(emitted[0].Event.Attachments) != 1 || emitted[0].Event.Attachments[0].FileName != "note.ogg" {
		t.Fatalf("expected inbound email with lightweight attachment metadata and zero binary audio download when VoiceOnly=true, got %+v", emitted[0])
	}
	if emitted[1].Event.Direction != event.DirectionOutbound || emitted[1].Event.BodyText != "Recebido!" {
		t.Fatalf("expected outbound email from RFC 6154 \\Sent folder, got %+v", emitted[1])
	}

	// Verify strictly read-only IMAP commands (never SELECT or STORE).
	cmdsMu.Lock()
	defer cmdsMu.Unlock()
	for _, cmd := range seenCommands {
		if strings.HasPrefix(cmd, "SELECT ") || strings.HasPrefix(cmd, "STORE ") || strings.HasPrefix(cmd, "UID STORE ") {
			t.Fatalf("read-only violation: saw mutating IMAP command %q", cmd)
		}
		if strings.HasPrefix(cmd, "UID FETCH ") && !strings.Contains(cmd, "BODY.PEEK[]") {
			t.Fatalf("read-only violation: UID FETCH without BODY.PEEK[]: %q", cmd)
		}
	}
}

type atomicBool struct {
	mu sync.Mutex
	v  bool
}

func (a *atomicBool) Set(v bool) { a.mu.Lock(); a.v = v; a.mu.Unlock() }
func (a *atomicBool) Get() bool  { a.mu.Lock(); defer a.mu.Unlock(); return a.v }
