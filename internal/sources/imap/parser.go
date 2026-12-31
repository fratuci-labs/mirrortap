package imap

import (
	"bytes"
	"errors"
	"html"
	"io"
	"mime"
	"mime/multipart"
	"mime/quotedprintable"
	"net/mail"
	"regexp"
	"strings"
	"time"
	"encoding/base64"

	"github.com/fratuci-labs/mirrortap/internal/event"
)

// ParsedEmail holds RFC 5322 + RFC 2047 decoded headers, stripped text body, and attachments.
type ParsedEmail struct {
	MessageID          string
	InReplyTo          string
	References         []string
	ThreadID           string
	Subject            string
	Date               time.Time
	SenderAddress      string
	SenderName         string
	RecipientAddresses []string
	CleanBody          string
	Attachments        []event.Attachment
	AttachmentPayloads [][]byte
	IsBulkOrAuto       bool
	IsServerSpam       bool
}

// ParseRFC5322 parses a raw RFC 5322 email, decoding RFC 2047 headers and MIME parts in pure Go.
func ParseRFC5322(raw []byte) (ParsedEmail, error) {
	msg, err := mail.ReadMessage(bytes.NewReader(raw))
	if err != nil {
		return ParsedEmail{}, err
	}
	dec := &mime.WordDecoder{CharsetReader: legacyCharsetReader}
	decodeHdr := func(v string) string {
		if d, dErr := dec.DecodeHeader(v); dErr == nil {
			return strings.ToValidUTF8(strings.TrimSpace(d), "")
		}
		return strings.ToValidUTF8(strings.TrimSpace(v), "")
	}

	var out ParsedEmail
	out.MessageID = strings.TrimSpace(msg.Header.Get("Message-ID"))
	out.InReplyTo = strings.TrimSpace(msg.Header.Get("In-Reply-To"))
	if refsRaw := strings.TrimSpace(msg.Header.Get("References")); refsRaw != "" {
		out.References = strings.Fields(refsRaw)
	}
	switch {
	case len(out.References) > 0:
		out.ThreadID = out.References[0]
	case out.InReplyTo != "":
		out.ThreadID = out.InReplyTo
	default:
		out.ThreadID = out.MessageID
	}

	out.Subject = decodeHdr(msg.Header.Get("Subject"))
	if d, dErr := msg.Header.Date(); dErr == nil {
		out.Date = d.UTC()
	}

	// Detect standard spam / bulk / auto-reply protocol headers.
	spamFlag := strings.ToLower(strings.TrimSpace(msg.Header.Get("X-Spam-Flag")))
	spamStatus := strings.ToLower(strings.TrimSpace(msg.Header.Get("X-Spam-Status")))
	if strings.HasPrefix(spamFlag, "yes") || spamFlag == "true" || strings.HasPrefix(spamStatus, "yes") {
		out.IsServerSpam = true
	}
	prec := strings.ToLower(strings.TrimSpace(msg.Header.Get("Precedence")))
	autoSub := strings.ToLower(strings.TrimSpace(msg.Header.Get("Auto-Submitted")))
	if prec == "bulk" || prec == "list" || prec == "junk" || prec == "auto_reply" ||
		(autoSub != "" && autoSub != "no") ||
		strings.TrimSpace(msg.Header.Get("List-Unsubscribe")) != "" {
		out.IsBulkOrAuto = true
	}

	addrParser := &mail.AddressParser{WordDecoder: dec}
	if list, aErr := addrParser.ParseList(msg.Header.Get("From")); aErr == nil && len(list) > 0 {
		out.SenderAddress = strings.ToLower(strings.TrimSpace(list[0].Address))
		out.SenderName = strings.TrimSpace(list[0].Name)
	} else {
		rawFrom := decodeHdr(msg.Header.Get("From"))
		if single, sErr := addrParser.Parse(rawFrom); sErr == nil && single != nil {
			out.SenderAddress = strings.ToLower(strings.TrimSpace(single.Address))
			out.SenderName = strings.TrimSpace(single.Name)
		} else {
			out.SenderAddress = strings.ToLower(rawFrom)
		}
	}

	for _, hdr := range []string{"To", "Cc"} {
		if rawHdr := strings.TrimSpace(msg.Header.Get(hdr)); rawHdr != "" {
			if list, lErr := addrParser.ParseList(rawHdr); lErr == nil {
				for _, a := range list {
					if addr := strings.ToLower(strings.TrimSpace(a.Address)); addr != "" {
						out.RecipientAddresses = append(out.RecipientAddresses, addr)
					}
				}
			}
		}
	}

	var plainParts, htmlParts []string
	if err := walkMIMEPart(
		msg.Header.Get("Content-Type"),
		msg.Header.Get("Content-Transfer-Encoding"),
		msg.Header.Get("Content-Disposition"),
		msg.Body,
		&plainParts, &htmlParts, &out.Attachments, &out.AttachmentPayloads,
	); err != nil {
		return ParsedEmail{}, err
	}

	bodyText := strings.Join(plainParts, "\n")
	if strings.TrimSpace(bodyText) == "" && len(htmlParts) > 0 {
		bodyText = StripHTML(strings.Join(htmlParts, "\n"))
	}
	out.CleanBody = StripQuotedHistory(bodyText)
	return out, nil
}

func walkMIMEPart(contentType, transferEnc, disposition string, body io.Reader, plainParts, htmlParts *[]string, atts *[]event.Attachment, payloads *[][]byte) error {
	if strings.TrimSpace(contentType) == "" {
		contentType = "text/plain; charset=utf-8"
	}
	mediaType, params, err := mime.ParseMediaType(contentType)
	if err != nil {
		mediaType = "text/plain"
		params = map[string]string{}
	}
	mediaType = strings.ToLower(mediaType)

	if strings.HasPrefix(mediaType, "multipart/") && params["boundary"] != "" {
		mr := multipart.NewReader(body, params["boundary"])
		for {
			part, pErr := mr.NextPart()
			if errors.Is(pErr, io.EOF) {
				break
			}
			if pErr != nil {
				return pErr
			}
			_ = walkMIMEPart(
				part.Header.Get("Content-Type"),
				part.Header.Get("Content-Transfer-Encoding"),
				part.Header.Get("Content-Disposition"),
				part, plainParts, htmlParts, atts, payloads,
			)
		}
		return nil
	}

	const maxPartBytes = 32 << 20
	decoded := decodeTransferEncoding(transferEnc, body)
	data, err := io.ReadAll(io.LimitReader(decoded, maxPartBytes+1))
	if err != nil {
		return err
	}

	dispType, dispParams, _ := mime.ParseMediaType(disposition)
	filename := dispParams["filename"]
	if filename == "" {
		filename = params["name"]
	}
	dec := &mime.WordDecoder{CharsetReader: legacyCharsetReader}
	if decodedName, dErr := dec.DecodeHeader(filename); dErr == nil && strings.TrimSpace(decodedName) != "" {
		filename = strings.TrimSpace(decodedName)
	}

	isAttachment := strings.EqualFold(dispType, "attachment") || (filename != "" && !strings.HasPrefix(mediaType, "text/"))
	if isAttachment || !strings.HasPrefix(mediaType, "text/") {
		totalSize := int64(len(data))
		keepPayload := data
		if int64(len(data)) > maxPartBytes {
			extra, _ := io.Copy(io.Discard, decoded)
			totalSize += extra
			keepPayload = nil
		}
		*atts = append(*atts, event.Attachment{
			Kind:      classifyMimeKind(mediaType),
			MimeType:  mediaType,
			FileName:  filename,
			SizeBytes: totalSize,
		})
		*payloads = append(*payloads, keepPayload)
		return nil
	}

	if int64(len(data)) > maxPartBytes {
		data = data[:maxPartBytes]
	}
	textUTF8 := decodeBytesToUTF8(data, params["charset"])
	if mediaType == "text/html" {
		*htmlParts = append(*htmlParts, textUTF8)
	} else {
		*plainParts = append(*plainParts, textUTF8)
	}
	return nil
}

var windows1252C1 = [32]rune{
	0x20AC, 0x0081, 0x201A, 0x0192, 0x201E, 0x2026, 0x2020, 0x2021,
	0x02C6, 0x2030, 0x0160, 0x2039, 0x0152, 0x008D, 0x017D, 0x008F,
	0x0090, 0x2018, 0x2019, 0x201C, 0x201D, 0x2022, 0x2013, 0x2014,
	0x02DC, 0x2122, 0x0161, 0x203A, 0x0153, 0x009D, 0x017E, 0x0178,
}

func legacyCharsetReader(charset string, input io.Reader) (io.Reader, error) {
	raw, err := io.ReadAll(input)
	if err != nil {
		return nil, err
	}
	return strings.NewReader(decodeBytesToUTF8(raw, charset)), nil
}

func decodeBytesToUTF8(raw []byte, charset string) string {
	cs := strings.ToLower(strings.TrimSpace(charset))
	switch cs {
	case "iso-8859-1", "iso8859-1", "latin1", "latin-1", "iso-8859-15", "windows-1252", "cp1252":
		var b strings.Builder
		b.Grow(len(raw) + len(raw)/4)
		isWin := strings.Contains(cs, "1252")
		for _, by := range raw {
			if isWin && by >= 0x80 && by <= 0x9F {
				b.WriteRune(windows1252C1[by-0x80])
			} else {
				b.WriteRune(rune(by))
			}
		}
		return b.String()
	default:
		return strings.ToValidUTF8(string(raw), "\uFFFD")
	}
}

func decodeTransferEncoding(enc string, r io.Reader) io.Reader {
	switch strings.ToLower(strings.TrimSpace(enc)) {
	case "quoted-printable":
		return quotedprintable.NewReader(r)
	case "base64":
		return base64.NewDecoder(base64.StdEncoding, &wsStripReader{r: r})
	default:
		return r
	}
}

type wsStripReader struct{ r io.Reader }

func (w *wsStripReader) Read(p []byte) (int, error) {
	buf := make([]byte, len(p))
	n, err := w.r.Read(buf)
	out := 0
	for i := 0; i < n; i++ {
		if c := buf[i]; c != '\r' && c != '\n' && c != ' ' && c != '\t' {
			p[out] = c
			out++
		}
	}
	if out == 0 && err == nil {
		return w.Read(p)
	}
	return out, err
}

func classifyMimeKind(mt string) string {
	switch {
	case strings.HasPrefix(mt, "audio/"):
		return "audio"
	case strings.HasPrefix(mt, "image/"):
		return "image"
	case strings.HasPrefix(mt, "video/"):
		return "video"
	default:
		return "document"
	}
}

var (
	reStyleScript = regexp.MustCompile(`(?is)<(script|style)[^>]*>.*?</(script|style)>`)
	reBlockTag    = regexp.MustCompile(`(?i)</?(p|div|br|li|tr|h[1-6]|blockquote)[^>]*>`)
	reAnyTag      = regexp.MustCompile(`(?s)<[^>]+>`)
	reMultiBlank  = regexp.MustCompile(`\n{3,}`)
	reQuoteHeader = regexp.MustCompile(`(?i)^(?:Em\s+.+escreveu:|On\s+.+wrote:|-----+\s*Mensagem original\s*-----+|-+\s*Original Message\s*-+|De:\s+.+)$`)
)

// StripHTML removes HTML tags/scripts and collapses whitespace into clean text.
func StripHTML(rawHTML string) string {
	s := reStyleScript.ReplaceAllString(rawHTML, "")
	s = reBlockTag.ReplaceAllString(s, "\n")
	s = reAnyTag.ReplaceAllString(s, "")
	s = html.UnescapeString(s)
	lines := strings.Split(s, "\n")
	for i := range lines {
		lines[i] = strings.TrimSpace(lines[i])
	}
	return strings.TrimSpace(reMultiBlank.ReplaceAllString(strings.Join(lines, "\n"), "\n\n"))
}

// StripQuotedHistory removes inline ">" quoted replies and classic quote headers.
func StripQuotedHistory(text string) string {
	text = strings.ReplaceAll(text, "\r\n", "\n")
	var kept []string
	for _, line := range strings.Split(text, "\n") {
		trimmed := strings.TrimSpace(line)
		if reQuoteHeader.MatchString(trimmed) {
			break
		}
		if strings.HasPrefix(trimmed, ">") {
			continue
		}
		kept = append(kept, line)
	}
	return strings.TrimSpace(reMultiBlank.ReplaceAllString(strings.Join(kept, "\n"), "\n\n"))
}
