package whatsapp

import (
	"context"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waConsumerApplication"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.mau.fi/whatsmeow/util/gcmutil"
	"go.mau.fi/whatsmeow/util/hkdfutil"
	"google.golang.org/protobuf/proto"

	"github.com/fratuci-labs/mirrortap/internal/event"
)

// TranslateMessage maps a passive whatsmeow events.Message (create, edit, revoke, or tombstone)
// into the unified mirrortap event.Event schema.
func TranslateMessage(channelID string, v *events.Message, groupTitle string) (event.Event, bool) {
	if v == nil {
		return event.Event{}, false
	}
	chatJID := v.Info.Chat.ToNonAD().String()
	if chatJID == "" {
		return event.Event{}, false
	}
	senderJID := v.Info.Sender.ToNonAD().String()
	if senderJID == "" {
		senderJID = chatJID
	}

	dir := event.DirectionInbound
	if v.Info.IsFromMe {
		dir = event.DirectionOutbound
	}
	occ := v.Info.Timestamp.UTC()
	if occ.IsZero() {
		occ = time.Now().UTC()
	}

	ev := event.Event{
		ChannelType: event.ChannelWhatsApp,
		ChannelID:   channelID,
		EventType:   event.EventMessageCreated,
		MessageID:   string(v.Info.ID),
		ThreadID:    chatJID,
		IsGroup:     v.Info.IsGroup || strings.HasSuffix(strings.ToLower(chatJID), "@g.us"),
		Subject:     strings.TrimSpace(groupTitle),
		Direction:   dir,
		SenderID:    stripJIDDomain(senderJID),
		SenderName:  strings.TrimSpace(v.Info.PushName),
		OccurredAt:  event.FormatTimestamp(occ),
	}

	// Revoke tombstone in HistorySync.
	if v.Message == nil && v.RawMessage == nil {
		if v.SourceWebMsg != nil && v.SourceWebMsg.GetMessageStubType() == waWeb.WebMessageInfo_REVOKE {
			targetID := string(v.Info.ID)
			if v.SourceWebMsg.GetTargetMessageID() != nil && v.SourceWebMsg.GetTargetMessageID().GetID() != "" {
				targetID = v.SourceWebMsg.GetTargetMessageID().GetID()
			}
			if targetID == "" {
				return event.Event{}, false
			}
			ev.EventType = event.EventMessageDeleted
			ev.MessageID = targetID
			ev.TargetMessageID = targetID
			if revTS := v.SourceWebMsg.GetRevokeMessageTimestamp(); revTS > 0 {
				ev.OccurredAt = event.FormatTimestamp(time.Unix(int64(revTS), 0).UTC())
			}
			return ev, true
		}
		return event.Event{}, false
	}

	msg := v.Message
	if msg == nil {
		msg = v.RawMessage
	}

	pm := findProtocolMessage(v.Message)
	if pm == nil && v.RawMessage != nil && v.RawMessage != v.Message {
		pm = findProtocolMessage(v.RawMessage)
	}

	if pm != nil {
		switch pm.GetType() {
		case waE2E.ProtocolMessage_REVOKE:
			targetID := pm.GetKey().GetID()
			if targetID == "" {
				targetID = string(v.Info.MsgMetaInfo.TargetID)
			}
			if targetID == "" {
				return event.Event{}, false
			}
			ev.EventType = event.EventMessageDeleted
			ev.TargetMessageID = targetID
			return ev, true

		case waE2E.ProtocolMessage_MESSAGE_EDIT:
			ev.EventType = event.EventMessageEdited
			targetID := pm.GetKey().GetID()
			if targetID == "" {
				targetID = string(v.Info.MsgMetaInfo.TargetID)
			}
			if targetID == "" {
				targetID = string(v.Info.ID)
			}
			ev.TargetMessageID = targetID
			if tsMs := pm.GetTimestampMS(); tsMs > 0 {
				ev.OccurredAt = event.FormatTimestamp(time.UnixMilli(tsMs).UTC())
			}
			if pm.GetEditedMessage() != nil {
				msg = pm.GetEditedMessage()
			}
		default:
			return event.Event{}, false
		}
	} else if v.IsEdit || v.Info.Edit == types.EditAttributeMessageEdit || v.Info.Edit == types.EditAttributeAdminEdit {
		ev.EventType = event.EventMessageEdited
		targetID := string(v.Info.MsgMetaInfo.TargetID)
		if targetID == "" {
			targetID = string(v.Info.ID)
		}
		ev.TargetMessageID = targetID
	} else if v.Info.Edit == types.EditAttributeSenderRevoke || v.Info.Edit == types.EditAttributeAdminRevoke {
		unwrapped := unwrapMessage(msg)
		if unwrapped.GetReactionMessage() != nil || unwrapped.GetEncReactionMessage() != nil || unwrapped.GetKeepInChatMessage() != nil {
			return event.Event{}, false
		}
		targetID := string(v.Info.MsgMetaInfo.TargetID)
		if targetID == "" {
			return event.Event{}, false
		}
		ev.EventType = event.EventMessageDeleted
		ev.TargetMessageID = targetID
		return ev, true
	}

	if findSecretEncryptedMessage(msg) != nil {
		return event.Event{}, false
	}

	body, atts := extractContent(unwrapMessage(msg))
	if strings.TrimSpace(body) == "" && len(atts) == 0 && (ev.EventType == event.EventMessageCreated || ev.EventType == event.EventMessageEdited) {
		return event.Event{}, false
	}
	ev.BodyText = body
	ev.Attachments = atts
	for _, a := range atts {
		if a.IsVoice {
			ev.IsVoice = true
			break
		}
	}
	return ev, true
}

// TranslateFBMessage converts Armadillo/ConsumerApplication messages (edits, revokes, text/media).
func TranslateFBMessage(channelID string, v *events.FBMessage, groupTitle string) (event.Event, bool) {
	if v == nil {
		return event.Event{}, false
	}
	ca := v.GetConsumerApplication()
	if ca == nil || ca.GetPayload() == nil {
		return event.Event{}, false
	}
	chatJID := v.Info.Chat.ToNonAD().String()
	if chatJID == "" {
		return event.Event{}, false
	}
	senderJID := v.Info.Sender.ToNonAD().String()
	if senderJID == "" {
		senderJID = chatJID
	}
	dir := event.DirectionInbound
	if v.Info.IsFromMe {
		dir = event.DirectionOutbound
	}

	ev := event.Event{
		ChannelType: event.ChannelWhatsApp,
		ChannelID:   channelID,
		EventType:   event.EventMessageCreated,
		MessageID:   string(v.Info.ID),
		ThreadID:    chatJID,
		IsGroup:     v.Info.IsGroup || strings.HasSuffix(strings.ToLower(chatJID), "@g.us"),
		Subject:     strings.TrimSpace(groupTitle),
		Direction:   dir,
		SenderID:    stripJIDDomain(senderJID),
		SenderName:  strings.TrimSpace(v.Info.PushName),
		OccurredAt:  event.FormatTimestamp(v.Info.Timestamp.UTC()),
	}

	payload := ca.GetPayload()
	if appData := payload.GetApplicationData(); appData != nil {
		if rev := appData.GetRevoke(); rev != nil {
			targetID := rev.GetKey().GetID()
			if targetID == "" {
				targetID = string(v.Info.MsgMetaInfo.TargetID)
			}
			if targetID == "" {
				return event.Event{}, false
			}
			ev.EventType = event.EventMessageDeleted
			ev.TargetMessageID = targetID
			return ev, true
		}
		return event.Event{}, false
	}

	content := payload.GetContent()
	if content == nil {
		return event.Event{}, false
	}
	if ed := content.GetEditMessage(); ed != nil {
		targetID := ed.GetKey().GetID()
		if targetID == "" {
			targetID = string(v.Info.MsgMetaInfo.TargetID)
		}
		if targetID == "" {
			targetID = string(v.Info.ID)
		}
		ev.EventType = event.EventMessageEdited
		ev.TargetMessageID = targetID
		ev.BodyText = ed.GetMessage().GetText()
		if strings.TrimSpace(ev.BodyText) == "" {
			return event.Event{}, false
		}
		if tsMs := ed.GetTimestampMS(); tsMs > 0 {
			ev.OccurredAt = event.FormatTimestamp(time.UnixMilli(tsMs).UTC())
		}
		return ev, true
	}

	body, atts := extractFBContent(content)
	if strings.TrimSpace(body) == "" && len(atts) == 0 {
		return event.Event{}, false
	}
	ev.BodyText = body
	ev.Attachments = atts
	for _, a := range atts {
		if a.IsVoice {
			ev.IsVoice = true
			break
		}
	}
	return ev, true
}

func extractFBContent(c *waConsumerApplication.ConsumerApplication_Content) (string, []event.Attachment) {
	switch {
	case c.GetMessageText() != nil:
		return c.GetMessageText().GetText(), nil
	case c.GetExtendedTextMessage() != nil:
		return c.GetExtendedTextMessage().GetText().GetText(), nil
	case c.GetImageMessage() != nil:
		return c.GetImageMessage().GetCaption().GetText(), []event.Attachment{{Kind: "image", MimeType: "image/jpeg"}}
	case c.GetAudioMessage() != nil:
		isVoice := c.GetAudioMessage().GetPTT()
		return "", []event.Attachment{{Kind: "audio", MimeType: "audio/ogg", IsVoice: isVoice}}
	case c.GetDocumentMessage() != nil:
		return "", []event.Attachment{{Kind: "document", MimeType: "application/octet-stream", FileName: c.GetDocumentMessage().GetFileName()}}
	case c.GetVideoMessage() != nil:
		return c.GetVideoMessage().GetCaption().GetText(), []event.Attachment{{Kind: "video", MimeType: "video/mp4"}}
	case c.GetStickerMessage() != nil:
		return "", []event.Attachment{{Kind: "sticker", MimeType: "image/webp"}}
	}
	return "", nil
}

func extractContent(msg *waE2E.Message) (string, []event.Attachment) {
	if msg == nil {
		return "", nil
	}
	switch {
	case msg.GetConversation() != "":
		return msg.GetConversation(), nil
	case msg.GetExtendedTextMessage() != nil:
		return msg.GetExtendedTextMessage().GetText(), nil
	case msg.GetImageMessage() != nil:
		im := msg.GetImageMessage()
		return im.GetCaption(), []event.Attachment{{
			Kind:      "image",
			MimeType:  nonEmpty(im.GetMimetype(), "image/jpeg"),
			SizeBytes: int64(im.GetFileLength()),
		}}
	case msg.GetAudioMessage() != nil:
		au := msg.GetAudioMessage()
		isVoice := au.GetPTT()
		fn := "audio.ogg"
		if isVoice {
			fn = "voice.ogg"
		}
		return "", []event.Attachment{{
			Kind:            "audio",
			MimeType:        nonEmpty(au.GetMimetype(), "audio/ogg; codecs=opus"),
			FileName:        fn,
			SizeBytes:       int64(au.GetFileLength()),
			DurationSeconds: int(au.GetSeconds()),
			IsVoice:         isVoice,
		}}
	case msg.GetDocumentMessage() != nil:
		doc := msg.GetDocumentMessage()
		return doc.GetCaption(), []event.Attachment{{
			Kind:      "document",
			MimeType:  nonEmpty(doc.GetMimetype(), "application/octet-stream"),
			FileName:  doc.GetFileName(),
			SizeBytes: int64(doc.GetFileLength()),
		}}
	case msg.GetVideoMessage() != nil:
		vid := msg.GetVideoMessage()
		return vid.GetCaption(), []event.Attachment{{
			Kind:            "video",
			MimeType:        nonEmpty(vid.GetMimetype(), "video/mp4"),
			SizeBytes:       int64(vid.GetFileLength()),
			DurationSeconds: int(vid.GetSeconds()),
		}}
	case msg.GetStickerMessage() != nil:
		stk := msg.GetStickerMessage()
		return "", []event.Attachment{{
			Kind:      "sticker",
			MimeType:  nonEmpty(stk.GetMimetype(), "image/webp"),
			SizeBytes: int64(stk.GetFileLength()),
		}}
	}
	return "", nil
}

func findProtocolMessage(msg *waE2E.Message) *waE2E.ProtocolMessage {
	cur := msg
	for depth := 0; depth < 10 && cur != nil; depth++ {
		if pm := cur.GetProtocolMessage(); pm != nil {
			return pm
		}
		next := stepUnwrap(cur, false)
		if next == nil || next == cur {
			return nil
		}
		cur = next
	}
	return nil
}

func findSecretEncryptedMessage(msg *waE2E.Message) *waE2E.SecretEncryptedMessage {
	cur := msg
	for depth := 0; depth < 10 && cur != nil; depth++ {
		if sec := cur.GetSecretEncryptedMessage(); sec != nil {
			return sec
		}
		next := stepUnwrap(cur, false)
		if next == nil || next == cur {
			return nil
		}
		cur = next
	}
	return nil
}

func stepUnwrap(cur *waE2E.Message, unwrapEditProtocol bool) *waE2E.Message {
	if cur == nil {
		return nil
	}
	switch {
	case unwrapEditProtocol && cur.GetProtocolMessage() != nil && cur.GetProtocolMessage().GetEditedMessage() != nil:
		return cur.GetProtocolMessage().GetEditedMessage()
	case cur.GetDeviceSentMessage() != nil && cur.GetDeviceSentMessage().GetMessage() != nil:
		return cur.GetDeviceSentMessage().GetMessage()
	case cur.GetEditedMessage() != nil && cur.GetEditedMessage().GetMessage() != nil:
		return cur.GetEditedMessage().GetMessage()
	case cur.GetEphemeralMessage() != nil && cur.GetEphemeralMessage().GetMessage() != nil:
		return cur.GetEphemeralMessage().GetMessage()
	case cur.GetDocumentWithCaptionMessage() != nil && cur.GetDocumentWithCaptionMessage().GetMessage() != nil:
		return cur.GetDocumentWithCaptionMessage().GetMessage()
	case cur.GetViewOnceMessage() != nil && cur.GetViewOnceMessage().GetMessage() != nil:
		return cur.GetViewOnceMessage().GetMessage()
	case cur.GetViewOnceMessageV2() != nil && cur.GetViewOnceMessageV2().GetMessage() != nil:
		return cur.GetViewOnceMessageV2().GetMessage()
	case cur.GetViewOnceMessageV2Extension() != nil && cur.GetViewOnceMessageV2Extension().GetMessage() != nil:
		return cur.GetViewOnceMessageV2Extension().GetMessage()
	case cur.GetAssociatedChildMessage() != nil && cur.GetAssociatedChildMessage().GetMessage() != nil:
		return cur.GetAssociatedChildMessage().GetMessage()
	case cur.GetGroupMentionedMessage() != nil && cur.GetGroupMentionedMessage().GetMessage() != nil:
		return cur.GetGroupMentionedMessage().GetMessage()
	case cur.GetBotInvokeMessage() != nil && cur.GetBotInvokeMessage().GetMessage() != nil:
		return cur.GetBotInvokeMessage().GetMessage()
	case cur.GetSpoilerMessage() != nil && cur.GetSpoilerMessage().GetMessage() != nil:
		return cur.GetSpoilerMessage().GetMessage()
	default:
		return nil
	}
}

func unwrapMessage(msg *waE2E.Message) *waE2E.Message {
	cur := msg
	for depth := 0; depth < 10 && cur != nil; depth++ {
		next := stepUnwrap(cur, true)
		if next == nil || next == cur {
			return cur
		}
		cur = next
	}
	return cur
}

// ResolveSecretEncryptedEdit decrypts waE2E.SecretEncryptedMessage edits (including LID/PN alias matrices).
func ResolveSecretEncryptedEdit(ctx context.Context, cli *whatsmeow.Client, origEvt *events.Message, localLID map[string]types.JID) (*events.Message, bool) {
	if origEvt == nil {
		return nil, false
	}
	secEnc := findSecretEncryptedMessage(origEvt.Message)
	if secEnc == nil && origEvt.RawMessage != nil && origEvt.RawMessage != origEvt.Message {
		secEnc = findSecretEncryptedMessage(origEvt.RawMessage)
	}
	if secEnc == nil {
		return origEvt, true
	}

	encType := secEnc.GetSecretEncType()
	isMsgEdit := encType == waE2E.SecretEncryptedMessage_MESSAGE_EDIT ||
		(encType == waE2E.SecretEncryptedMessage_UNKNOWN &&
			(origEvt.IsEdit || origEvt.Info.Edit == types.EditAttributeMessageEdit || origEvt.Info.Edit == types.EditAttributeAdminEdit))
	if !isMsgEdit {
		return nil, false
	}

	targetID := strings.TrimSpace(secEnc.GetTargetMessageKey().GetID())
	if targetID == "" {
		targetID = strings.TrimSpace(string(origEvt.Info.MsgMetaInfo.TargetID))
	}
	if targetID == "" {
		return nil, false
	}

	var decrypted *waE2E.Message
	if cli != nil && cli.Store != nil && cli.Store.MsgSecrets != nil {
		probe := *origEvt
		probe.Message = &waE2E.Message{
			SecretEncryptedMessage: secEnc,
			MessageContextInfo:     origEvt.Message.GetMessageContextInfo(),
		}
		if dec, err := cli.DecryptSecretEncryptedMessage(ctx, &probe); err == nil && dec != nil {
			decrypted = dec
		}
		if decrypted == nil {
			decrypted = decryptEditWithAliasMatrix(ctx, cli, origEvt, secEnc, targetID, localLID)
		}
	}
	if decrypted == nil {
		return nil, false
	}

	out := *origEvt
	out.IsEdit = true
	out.Info.Edit = types.EditAttributeMessageEdit
	out.Info.MsgMetaInfo.TargetID = types.MessageID(targetID)
	out.Message = decrypted
	out.RawMessage = decrypted
	return &out, true
}

func decryptEditWithAliasMatrix(ctx context.Context, cli *whatsmeow.Client, origEvt *events.Message, secEnc *waE2E.SecretEncryptedMessage, targetID string, localLID map[string]types.JID) *waE2E.Message {
	if cli == nil || cli.Store == nil || cli.Store.MsgSecrets == nil {
		return nil
	}
	addExpanded := func(dst *[]types.JID, seen map[string]bool, raw types.JID) {
		norm := normalizeJIDServer(raw)
		if norm.IsEmpty() || norm.User == "" {
			return
		}
		push := func(j types.JID) {
			clean := j.ToNonAD()
			if clean.IsEmpty() || clean.User == "" {
				return
			}
			s := clean.String()
			if !seen[s] {
				seen[s] = true
				*dst = append(*dst, clean)
			}
		}
		push(norm)
		if norm.Server == types.HiddenUserServer {
			if localLID != nil {
				if pn, ok := localLID[norm.User]; ok && !pn.IsEmpty() {
					push(normalizeJIDServer(pn))
				}
			}
			if cli.Store.LIDs != nil {
				if pn, err := cli.Store.LIDs.GetPNForLID(ctx, norm); err == nil && !pn.IsEmpty() {
					push(normalizeJIDServer(pn))
				}
			}
		} else if norm.Server == types.DefaultUserServer && cli.Store.LIDs != nil {
			if lid, err := cli.Store.LIDs.GetLIDForPN(ctx, norm); err == nil && !lid.IsEmpty() {
				push(normalizeJIDServer(lid))
			}
		}
	}

	var chatCands, senderCands []types.JID
	seenChats, seenSenders := make(map[string]bool), make(map[string]bool)
	addExpanded(&chatCands, seenChats, origEvt.Info.Chat)
	addExpanded(&chatCands, seenChats, origEvt.Info.RecipientAlt)
	addExpanded(&senderCands, seenSenders, origEvt.Info.Sender)
	addExpanded(&senderCands, seenSenders, origEvt.Info.SenderAlt)
	if origEvt.Info.IsFromMe || secEnc.GetTargetMessageKey().GetFromMe() {
		addExpanded(&senderCands, seenSenders, cli.Store.GetJID())
		addExpanded(&senderCands, seenSenders, cli.Store.GetLID())
	} else {
		addExpanded(&senderCands, seenSenders, origEvt.Info.Chat)
	}

	var baseKey []byte
	for _, cJID := range chatCands {
		for _, sJID := range senderCands {
			secret, storedOrig, err := cli.Store.MsgSecrets.GetMessageSecret(ctx, cJID, sJID, types.MessageID(targetID))
			if err == nil && len(secret) == 32 {
				baseKey = secret
				addExpanded(&senderCands, seenSenders, storedOrig)
				break
			}
		}
		if len(baseKey) == 32 {
			break
		}
	}
	if len(baseKey) != 32 {
		return nil
	}

	const editUseCase = "Message Edit"
	for _, origCand := range senderCands {
		oStr := origCand.ToNonAD().String()
		for _, modCand := range senderCands {
			mStr := modCand.ToNonAD().String()
			info := make([]byte, 0, len(targetID)+len(oStr)+len(mStr)+len(editUseCase))
			info = append(info, targetID...)
			info = append(info, oStr...)
			info = append(info, mStr...)
			info = append(info, editUseCase...)
			key := hkdfutil.SHA256(baseKey, nil, info, 32)
			plain, err := gcmutil.Decrypt(key, secEnc.GetEncIV(), secEnc.GetEncPayload(), nil)
			if err != nil {
				continue
			}
			var dec waE2E.Message
			if proto.Unmarshal(plain, &dec) == nil {
				return &dec
			}
		}
	}
	return nil
}

func buildHistorySyncLIDMap(mappings []*waHistorySync.PhoneNumberToLIDMapping, convs []*waHistorySync.Conversation) map[string]types.JID {
	out := make(map[string]types.JID, len(mappings)+len(convs))
	put := func(lidRaw, pnRaw string) {
		lidJID, lErr := types.ParseJID(strings.TrimSpace(lidRaw))
		pnJID, pErr := types.ParseJID(strings.TrimSpace(pnRaw))
		if lErr != nil || pErr != nil || lidJID.User == "" || pnJID.User == "" {
			return
		}
		pnJID = normalizeJIDServer(pnJID)
		if pnJID.Server == types.DefaultUserServer {
			out[lidJID.User] = pnJID
		}
	}
	for _, m := range mappings {
		if m != nil {
			put(m.GetLidJID(), m.GetPnJID())
		}
	}
	for _, c := range convs {
		if c != nil {
			put(c.GetLidJID(), c.GetPnJID())
			put(c.GetAccountLid(), c.GetPnJID())
		}
	}
	return out
}

func normalizeJIDServer(j types.JID) types.JID {
	clean := j.ToNonAD()
	switch clean.Server {
	case types.HostedServer, types.LegacyUserServer:
		clean.Server = types.DefaultUserServer
	case types.HostedLIDServer:
		clean.Server = types.HiddenUserServer
	}
	return clean
}

func resolveCanonicalJID(ctx context.Context, cli *whatsmeow.Client, primary, alt types.JID, localLID map[string]types.JID) types.JID {
	clean := normalizeJIDServer(primary)
	if clean.IsEmpty() || clean.Server != types.HiddenUserServer || clean.User == "" {
		return clean
	}
	cleanAlt := normalizeJIDServer(alt)
	if cleanAlt.Server == types.DefaultUserServer && cleanAlt.User != "" {
		return cleanAlt
	}
	if localLID != nil {
		if pn, ok := localLID[clean.User]; ok && !pn.IsEmpty() {
			return pn.ToNonAD()
		}
	}
	if cli != nil && cli.Store != nil {
		ownLID := cli.Store.GetLID().ToNonAD()
		ownPN := cli.Store.GetJID().ToNonAD()
		if ownLID.User != "" && ownPN.User != "" && clean.User == ownLID.User {
			return normalizeJIDServer(ownPN)
		}
		if cli.Store.LIDs != nil {
			if pn, err := cli.Store.LIDs.GetPNForLID(ctx, clean); err == nil && !pn.IsEmpty() {
				return normalizeJIDServer(pn)
			}
		}
	}
	return clean
}

func isSelfChat(ctx context.Context, cli *whatsmeow.Client, chatJID types.JID, localLID map[string]types.JID) bool {
	if cli == nil || cli.Store == nil || chatJID.IsEmpty() {
		return false
	}
	clean := normalizeJIDServer(chatJID)
	if clean.User == "" || clean.Server == types.GroupServer || clean.Server == types.BroadcastServer || clean.Server == types.NewsletterServer {
		return false
	}
	ownPN := normalizeJIDServer(cli.Store.GetJID())
	ownLID := normalizeJIDServer(cli.Store.GetLID())
	if (ownPN.User != "" && clean.User == ownPN.User) || (ownLID.User != "" && clean.User == ownLID.User) {
		return true
	}
	resolved := resolveCanonicalJID(ctx, cli, clean, types.EmptyJID, localLID)
	return (ownPN.User != "" && resolved.User == ownPN.User) || (ownLID.User != "" && resolved.User == ownLID.User)
}

func stripJIDDomain(jid string) string {
	if idx := strings.IndexByte(jid, '@'); idx > 0 {
		return jid[:idx]
	}
	return jid
}

func nonEmpty(v, fallback string) string {
	if strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return fallback
}
