package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	whatsmeow "go.mau.fi/whatsmeow"
	waCommon "go.mau.fi/whatsmeow/proto/waCommon"
	waE2E "go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// Handler wires whatsmeow events into the store.
type Handler struct {
	client *whatsmeow.Client
	store  *Store
	cfg    Config
	log    waLog.Logger

	sendMu    sync.Mutex
	sendTimes []time.Time // rolling window for the send rate limit
}

// claimSendSlot atomically enforces the per-minute send budget: tool handlers
// run concurrently, so checking and recording must be one operation.
func (h *Handler) claimSendSlot() bool {
	limit := h.cfg.MaxSendsPerMinute
	if limit < 0 {
		return true
	}
	if limit == 0 {
		limit = 20
	}
	now := time.Now()
	h.sendMu.Lock()
	defer h.sendMu.Unlock()
	kept := h.sendTimes[:0]
	for _, t := range h.sendTimes {
		if now.Sub(t) < time.Minute {
			kept = append(kept, t)
		}
	}
	h.sendTimes = kept
	if len(h.sendTimes) >= limit {
		return false
	}
	h.sendTimes = append(h.sendTimes, now)
	return true
}

// extracted holds the normalized data of one WhatsApp message.
type extracted struct {
	content    string
	msgType    string
	caption    string
	mediaType  string // image | video | audio | document
	filename   string
	url        string
	directPath string
	mediaKey   []byte
	fileSHA    []byte
	fileEncSHA []byte
	fileLength int64
	quotedID   string
	quotedText string
	forwarded  bool
	hasMedia   bool
}

func (h *Handler) Register() {
	h.client.AddEventHandler(func(raw any) {
		switch evt := raw.(type) {
		case *events.Message:
			h.handleMessage(evt)
		case *events.HistorySync:
			h.handleHistorySync(evt)
		case *events.DeleteForMe:
			if evt.MessageID != "" {
				h.store.MarkDeleted(context.Background(), evt.ChatJID.String(), string(evt.MessageID), true)
			}
		case *events.Connected:
			h.log.Infof("connected to WhatsApp")
		case *events.LoggedOut:
			h.log.Warnf("logged out: run `mcp-whatsapp pair` to link the device again")
		}
	})
}

func (h *Handler) handleMessage(evt *events.Message) {
	ctx := context.Background()
	info := evt.Info
	msg := evt.Message
	if msg == nil {
		return
	}
	chatJID := info.Chat.String()
	now := info.Timestamp.Unix()

	// Status broadcasts and newsletters are not personal chats.
	if info.Chat.Server == types.BroadcastServer || info.Chat.Server == types.NewsletterServer {
		return
	}

	// Message edits: the event wraps the edited content.
	if evt.IsEdit {
		if proto := msg.GetProtocolMessage(); proto != nil {
			if edited := proto.GetEditedMessage(); edited != nil {
				newText := firstText(edited)
				newCap := firstCaption(edited)
				content := newText
				if newCap != "" {
					content = strings.TrimSpace(newText + "\n" + newCap)
				}
				h.store.ApplyEdit(ctx, chatJID, info.ID, content, now)
			}
		}
		return
	}

	// Delete-for-everyone revokes arrive as a ProtocolMessage REVOKE.
	if proto := msg.GetProtocolMessage(); proto != nil && proto.GetType() == waE2E.ProtocolMessage_REVOKE {
		if key := proto.GetKey(); key != nil && key.GetID() != "" {
			if ok, _ := h.store.MarkDeleted(ctx, chatJID, key.GetID(), true); ok {
				h.log.Infof("message %s in %s was deleted", key.GetID(), chatJID)
			}
		}
		return
	}

	ex := extractMessageData(msg)
	if ex.content == "" && !ex.hasMedia && ex.msgType == "" {
		// Keep unusual message types instead of silently dropping them.
		if info.Type != "" && info.Type != "chat" {
			ex.msgType = info.Type
			ex.content = fmt.Sprintf("[%s message]", info.Type)
		} else {
			return
		}
	}

	sender := h.resolveSender(ctx, info.MessageSource)
	if info.IsFromMe {
		sender = h.ownJID().String()
	}
	senderName := h.senderName(ctx, sender, info.PushName)
	h.store.UpsertContact(ctx, sender, senderName)

	name := h.chatName(ctx, info.Chat, "", "", info.PushName, sender)
	h.store.UpsertChat(ctx, chatJID, name, now)

	if ex.hasMedia && ex.filename == "" {
		ex.filename = fallbackMediaName(info.ID, ex.mediaType)
	}

	row := &MsgRow{
		ID:          info.ID,
		ChatJID:     chatJID,
		Sender:      sender,
		Content:     ex.content,
		Timestamp:   now,
		IsFromMe:    info.IsFromMe,
		MessageType: typeOr(ex.msgType, "text"),
		MediaType:   ex.mediaType,
		Filename:    ex.filename,
		URL:         ex.url,
		DirectPath:  ex.directPath,
		MediaKey:    ex.mediaKey,
		FileSHA256:  ex.fileSHA,
		FileEncSHA:  ex.fileEncSHA,
		FileLength:  ex.fileLength,
		Caption:     ex.caption,
		Forwarded:   ex.forwarded,
		QuotedID:    ex.quotedID,
		QuotedText:  ex.quotedText,
	}
	if err := h.store.StoreMessage(ctx, row); err != nil {
		h.log.Warnf("failed to store message %s in %s: %v", info.ID, chatJID, err)
		return
	}

	// Optional post-store hooks: auto-download attachments, webhook dispatch.
	if h.cfg.AutoMedia && ex.hasMedia {
		go func(chatJID, msgID string) {
			if _, _, _, err := h.downloadMedia(context.Background(), chatJID, msgID); err != nil {
				h.log.Debugf("auto media %s: %v", msgID, err)
			}
		}(chatJID, info.ID)
	}
	if h.cfg.WebhookURL != "" {
		go h.notifyWebhook(row)
	}

	direction := "←"
	if info.IsFromMe {
		direction = "→"
	}
	if !h.cfg.Quiet {
		h.log.Infof("%s %s %s: %s", info.Timestamp.Format("2006-01-02 15:04:05"), direction, chatJID, preview(ex.content, ex.caption))
	}
}

// notifyWebhook POSTs a stored message to the configured webhook URL. Failures
// are logged and never block message handling.
func (h *Handler) notifyWebhook(row *MsgRow) {
	payload, err := json.Marshal(map[string]any{
		"event":       "message",
		"id":          row.ID,
		"chat_jid":    row.ChatJID,
		"sender":      row.Sender,
		"sender_name": row.SenderName,
		"content":     row.Content,
		"caption":     row.Caption,
		"media_type":  row.MediaType,
		"is_from_me":  row.IsFromMe,
		"timestamp":   isoTime(row.Timestamp),
	})
	if err != nil {
		return
	}
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Post(h.cfg.WebhookURL, "application/json", bytes.NewReader(payload))
	if err != nil {
		h.log.Debugf("webhook: %v", err)
		return
	}
	resp.Body.Close()
}

// handleHistorySync stores historical conversations (runs after first pairing
// and on demand; whatsmeow requests the history automatically on connect).
func (h *Handler) handleHistorySync(evt *events.HistorySync) {
	ctx := context.Background()
	if evt.Data == nil {
		return
	}
	stored := 0
	for _, conv := range evt.Data.GetConversations() {
		convID := conv.GetID()
		if convID == "" {
			continue
		}
		jid, err := types.ParseJID(convID)
		if err != nil {
			h.log.Warnf("history sync: bad chat JID %q: %v", convID, err)
			continue
		}
		chatJID := jid.String()
		name := h.chatName(ctx, jid, conv.GetName(), conv.GetDisplayName(), "", "")

		for _, hmsg := range conv.GetMessages() {
			wmi := hmsg.GetMessage()
			if wmi == nil || wmi.GetMessage() == nil {
				continue
			}
			ts := int64(wmi.GetMessageTimestamp())
			if ts == 0 {
				continue
			}
			key := wmi.GetKey()
			msgID := key.GetID()
			if msgID == "" {
				continue
			}

			ex := extractMessageData(wmi.GetMessage())
			if ex.content == "" && !ex.hasMedia {
				continue
			}

			isFromMe := key.GetFromMe()
			sender := h.historySender(ctx, jid, key, isFromMe)
			if isFromMe {
				sender = h.ownJID().String()
			}
			if sender != "" {
				h.store.UpsertContact(ctx, sender, h.senderName(ctx, sender, wmi.GetPushName()))
			}
			if ex.hasMedia && ex.filename == "" {
				ex.filename = fallbackMediaName(msgID, ex.mediaType)
			}

			row := &MsgRow{
				ID:          msgID,
				ChatJID:     chatJID,
				Sender:      sender,
				Content:     ex.content,
				Timestamp:   ts,
				IsFromMe:    isFromMe,
				MessageType: typeOr(ex.msgType, "text"),
				MediaType:   ex.mediaType,
				Filename:    ex.filename,
				URL:         ex.url,
				DirectPath:  ex.directPath,
				MediaKey:    ex.mediaKey,
				FileSHA256:  ex.fileSHA,
				FileEncSHA:  ex.fileEncSHA,
				FileLength:  ex.fileLength,
				Caption:     ex.caption,
				Forwarded:   ex.forwarded,
				QuotedID:    ex.quotedID,
				QuotedText:  ex.quotedText,
			}
			if err := h.store.StoreMessage(ctx, row); err == nil {
				stored++
			}
		}
		// Refresh the chat's latest activity from its newest message.
		var lastTS int64
		for _, hmsg := range conv.GetMessages() {
			if hmsg.GetMessage() != nil && hmsg.GetMessage().GetMessageTimestamp() != 0 {
				lastTS = int64(hmsg.GetMessage().GetMessageTimestamp())
				break // messages arrive newest-first
			}
		}
		h.store.UpsertChat(ctx, chatJID, name, lastTS)
	}
	h.log.Infof("history sync stored %d messages", stored)
}

// extractMessageData converts a decrypted message into storage fields, covering
// text, media, reactions, polls, locations, contacts and quoted/forwarded data.
func extractMessageData(msg *waE2E.Message) extracted {
	var ex extracted

	// Messages sent from another of the user's own devices arrive wrapped;
	// whatsmeow does not unwrap these automatically.
	if ds := msg.GetDeviceSentMessage(); ds != nil {
		return extractMessageData(ds.GetMessage())
	}

	switch {
	case msg.GetConversation() != "":
		ex.content = msg.GetConversation()
		ex.msgType = "text"

	case msg.GetExtendedTextMessage() != nil:
		ext := msg.GetExtendedTextMessage()
		ex.content = ext.GetText()
		ex.msgType = "text"
		if ci := ext.GetContextInfo(); ci != nil {
			ex.forwarded = ci.GetIsForwarded()
			ex.quotedID = ci.GetStanzaID()
			ex.quotedText = firstText(ci.GetQuotedMessage())
		}

	case msg.GetImageMessage() != nil:
		img := msg.GetImageMessage()
		fillMedia(&ex, "image", img.GetURL(), img.GetDirectPath(), img.GetMediaKey(),
			img.GetFileSHA256(), img.GetFileEncSHA256(), img.GetFileLength())
		ex.caption = img.GetCaption()
		ex.content = ex.caption

	case msg.GetVideoMessage() != nil:
		vid := msg.GetVideoMessage()
		fillMedia(&ex, "video", vid.GetURL(), vid.GetDirectPath(), vid.GetMediaKey(),
			vid.GetFileSHA256(), vid.GetFileEncSHA256(), vid.GetFileLength())
		ex.caption = vid.GetCaption()
		ex.content = ex.caption

	case msg.GetAudioMessage() != nil:
		aud := msg.GetAudioMessage()
		fillMedia(&ex, "audio", aud.GetURL(), aud.GetDirectPath(), aud.GetMediaKey(),
			aud.GetFileSHA256(), aud.GetFileEncSHA256(), aud.GetFileLength())
		ex.msgType = "audio"

	case msg.GetDocumentMessage() != nil:
		doc := msg.GetDocumentMessage()
		fillMedia(&ex, "document", doc.GetURL(), doc.GetDirectPath(), doc.GetMediaKey(),
			doc.GetFileSHA256(), doc.GetFileEncSHA256(), doc.GetFileLength())
		ex.filename = doc.GetFileName()
		ex.caption = doc.GetCaption()
		ex.content = doc.GetCaption()

	case msg.GetStickerMessage() != nil:
		stk := msg.GetStickerMessage()
		fillMedia(&ex, "image", stk.GetURL(), stk.GetDirectPath(), stk.GetMediaKey(),
			stk.GetFileSHA256(), stk.GetFileEncSHA256(), stk.GetFileLength())
		ex.msgType = "sticker"

	case msg.GetLocationMessage() != nil:
		loc := msg.GetLocationMessage()
		ex.msgType = "location"
		ex.content = fmt.Sprintf("[Location: %f, %f] %s", loc.GetDegreesLatitude(), loc.GetDegreesLongitude(), loc.GetComment())

	case msg.GetLiveLocationMessage() != nil:
		loc := msg.GetLiveLocationMessage()
		ex.msgType = "location"
		ex.content = fmt.Sprintf("[Live location: %f, %f]", loc.GetDegreesLatitude(), loc.GetDegreesLongitude())

	case msg.GetContactMessage() != nil:
		ct := msg.GetContactMessage()
		ex.msgType = "contact"
		ex.content = fmt.Sprintf("[Contact card: %s %s]", ct.GetDisplayName(), ct.GetVcard())

	case msg.GetReactionMessage() != nil:
		react := msg.GetReactionMessage()
		ex.msgType = "reaction"
		ex.content = fmt.Sprintf("Reacted with %s", react.GetText())
		ex.quotedID = react.GetKey().GetID()

	case msg.GetPollCreationMessage() != nil:
		poll := msg.GetPollCreationMessage()
		ex.msgType = "poll"
		var opts []string
		for _, o := range poll.GetOptions() {
			opts = append(opts, o.GetOptionName())
		}
		ex.content = fmt.Sprintf("[Poll] %s (options: %s)", poll.GetName(), strings.Join(opts, ", "))

	case msg.GetGroupInviteMessage() != nil:
		inv := msg.GetGroupInviteMessage()
		ex.msgType = "group_invite"
		ex.content = fmt.Sprintf("[Group invite] %s", inv.GetGroupName())

	default:
		// Nothing recognizable; caller may fall back to info.Type.
	}
	return ex
}

// fillMedia copies the CDN metadata needed to later download the attachment.
// Capturing direct_path here is what keeps downloads working (the URL alone
// loses the signed path and returns 403).
func fillMedia(ex *extracted, mediaType, url, directPath string, mediaKey, sha, enc []byte, length uint64) {
	ex.mediaType = mediaType
	ex.hasMedia = true
	ex.url = url
	ex.directPath = directPath
	ex.mediaKey = mediaKey
	ex.fileSHA = sha
	ex.fileEncSHA = enc
	ex.fileLength = int64(length)
}

// firstText pulls the plain text out of an arbitrary message payload.
func firstText(msg *waE2E.Message) string {
	if msg == nil {
		return ""
	}
	if c := msg.GetConversation(); c != "" {
		return c
	}
	if ext := msg.GetExtendedTextMessage(); ext != nil {
		return ext.GetText()
	}
	return ""
}

func firstCaption(msg *waE2E.Message) string {
	switch {
	case msg.GetImageMessage() != nil:
		return msg.GetImageMessage().GetCaption()
	case msg.GetVideoMessage() != nil:
		return msg.GetVideoMessage().GetCaption()
	case msg.GetDocumentMessage() != nil:
		return msg.GetDocumentMessage().GetCaption()
	}
	return ""
}

// --- identity resolution ---

func (h *Handler) ownJID() types.JID {
	if h.client.Store != nil && h.client.Store.ID != nil {
		return h.client.Store.ID.ToNonAD() // strip the linked-device suffix
	}
	return types.EmptyJID
}

// resolveSender canonicalizes a message sender to a phone-number JID when the
// mapping is known (WhatsApp increasingly sends @lid addresses), stripping
// device suffixes (":28") so sender filters keep matching.
func (h *Handler) resolveSender(ctx context.Context, src types.MessageSource) string {
	return h.resolvePN(ctx, src.Sender, src.SenderAlt)
}

func (h *Handler) resolvePN(ctx context.Context, jid, alt types.JID) string {
	if jid.User == "" {
		return ""
	}
	if jid.Server == types.DefaultUserServer || jid.Server == types.GroupServer {
		return jid.ToNonAD().String()
	}
	if alt.Server == types.DefaultUserServer && alt.User != "" {
		return alt.ToNonAD().String()
	}
	if h.client.Store != nil && h.client.Store.LIDs != nil {
		if pn, err := h.client.Store.LIDs.GetPNForLID(ctx, jid); err == nil && pn.User != "" {
			return pn.ToNonAD().String()
		}
	}
	return jid.ToNonAD().String()
}

func (h *Handler) historySender(ctx context.Context, chatJID types.JID, key *waCommon.MessageKey, isFromMe bool) string {
	if part := key.GetParticipant(); part != "" {
		if jid, err := types.ParseJID(part); err == nil {
			return h.resolvePN(ctx, jid, types.EmptyJID)
		}
	}
	return chatJID.String() // DM counterpart, or the chat JID when the author is unknown
}

// senderName resolves a human-readable name for a sender.
func (h *Handler) senderName(ctx context.Context, senderJID, pushName string) string {
	if senderJID == "" {
		return ""
	}
	if jid, err := types.ParseJID(senderJID); err == nil {
		if contact, err := h.client.Store.Contacts.GetContact(ctx, jid); err == nil {
			for _, candidate := range []string{contact.FullName, contact.FirstName, contact.BusinessName, contact.PushName} {
				if candidate != "" {
					return candidate
				}
			}
		}
	}
	if name := h.store.GetSenderName(ctx, senderJID); name != "" {
		return name
	}
	if pushName != "" {
		return pushName
	}
	return jidUserPart(senderJID)
}

// chatName resolves the display name of a chat, preferring history-sync and
// server-provided names, then stored/derived contact names.
func (h *Handler) chatName(ctx context.Context, jid types.JID, histName, histDisplay, pushName, senderJID string) string {
	if histName != "" {
		return histName
	}
	if histDisplay != "" {
		return histDisplay
	}
	// "Message yourself" chats resolve to the own contact; label them clearly.
	// Checked before the cache because stale self-chats may hold the bare
	// phone number as their name.
	if pn := h.resolvePN(ctx, jid, types.EmptyJID); pn != "" && jidUserPart(pn) == h.ownJID().User {
		return "You"
	}
	if cached := h.store.GetChatName(ctx, jid.String()); cached != "" && cached != jid.User {
		return cached
	}
	if jid.Server == types.GroupServer || jid.Server == types.BroadcastServer {
		if info, err := h.client.GetGroupInfo(ctx, jid); err == nil && info.Name != "" {
			return info.Name
		}
		return "Group " + jid.User
	}
	if name := h.senderName(ctx, h.resolvePN(ctx, jid, types.EmptyJID), pushName); name != "" && name != jid.User {
		return name
	}
	if senderName := h.senderName(ctx, senderJID, ""); senderName != "" && senderName != jid.User {
		return senderName
	}
	return jid.User
}

// fallbackMediaName builds a collision-free filename keyed by message ID.
func fallbackMediaName(msgID, mediaType string) string {
	ext := map[string]string{"image": "jpg", "video": "mp4", "audio": "ogg", "document": "bin"}[mediaType]
	if ext == "" {
		ext = "bin"
	}
	return msgID + "." + ext
}

func preview(content, caption string) string {
	s := content
	if caption != "" {
		s = strings.TrimSpace(content + " | " + caption)
	}
	s = strings.ReplaceAll(s, "\n", " ")
	if len(s) > 80 {
		s = s[:80] + "…"
	}
	return s
}

func typeOr(t, def string) string {
	if t == "" {
		return def
	}
	return t
}
