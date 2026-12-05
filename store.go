package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

// Store is the message/chat/contact database. All timestamps are unix seconds
// (UTC) to avoid driver-specific time serialization ambiguity.
type Store struct {
	db *sql.DB
}

const msgCols = `id, chat_jid, sender, content, timestamp, is_from_me, message_type,
	COALESCE(media_type, ''), COALESCE(filename, ''), COALESCE(url, ''), COALESCE(direct_path, ''),
	media_key, file_sha256, file_enc_sha256, COALESCE(file_length, 0),
	COALESCE(caption, ''), edited, edit_timestamp, forwarded, deleted,
	COALESCE(quoted_id, ''), COALESCE(quoted_text, ''),
	COALESCE((SELECT name FROM contacts WHERE contacts.jid = messages.sender LIMIT 1), '') AS sender_name`

// insertCols is the plain column list for INSERT (no expressions allowed there).
const insertCols = `id, chat_jid, sender, content, timestamp, is_from_me, message_type,
	media_type, filename, url, direct_path, media_key, file_sha256, file_enc_sha256,
	file_length, caption, edited, edit_timestamp, forwarded, deleted, quoted_id, quoted_text`

// MsgRow is one stored message.
type MsgRow struct {
	ID          string
	ChatJID     string
	Sender      string
	Content     string
	Timestamp   int64
	IsFromMe    bool
	MessageType string
	MediaType   string
	Filename    string
	URL         string
	DirectPath  string
	MediaKey    []byte
	FileSHA256  []byte
	FileEncSHA  []byte
	FileLength  int64
	Caption     string
	Edited      bool
	EditTS      int64
	Forwarded   bool
	Deleted     bool
	QuotedID    string
	QuotedText  string
	SenderName  string
}

// OutgoingMessage carries the data needed to store a message we send ourselves.
type OutgoingMessage struct {
	ID          string
	ChatJID     string
	Content     string
	Timestamp   int64
	MessageType string
	MediaType   string
	Filename    string
	Caption     string
}

func OpenStore(dir string) (*Store, error) {
	// Private directory: contains message history and session keys.
	if err := mkdirPrivate(dir); err != nil {
		return nil, fmt.Errorf("failed to create store directory: %v", err)
	}
	db, err := sql.Open("sqlite", "file:"+dir+"/messages.db?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(0)")
	if err != nil {
		return nil, fmt.Errorf("failed to open message database: %v", err)
	}
	s := &Store{db: db}
	if err := s.migrate(); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

// OpenStoreReadOnly opens the message database without running migrations or
// taking any write path. Used by the offline digest MCP surface.
func OpenStoreReadOnly(dir string) (*Store, error) {
	path := dir + "/messages.db"
	if _, err := os.Stat(path); err != nil {
		return nil, fmt.Errorf("message database not found: %v", err)
	}
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(5000)&mode=ro")
	if err != nil {
		return nil, fmt.Errorf("failed to open message database: %v", err)
	}
	return &Store{db: db}, nil
}

func (s *Store) migrate() error {
	_, err := s.db.Exec(`
		CREATE TABLE IF NOT EXISTS chats (
			jid TEXT PRIMARY KEY,
			name TEXT,
			last_message_time INTEGER NOT NULL DEFAULT 0
		);
		CREATE TABLE IF NOT EXISTS contacts (
			jid TEXT PRIMARY KEY,
			name TEXT NOT NULL,
			updated INTEGER NOT NULL DEFAULT 0
		);
		CREATE TABLE IF NOT EXISTS messages (
			id TEXT NOT NULL,
			chat_jid TEXT NOT NULL,
			sender TEXT NOT NULL DEFAULT '',
			content TEXT NOT NULL DEFAULT '',
			timestamp INTEGER NOT NULL DEFAULT 0,
			is_from_me INTEGER NOT NULL DEFAULT 0,
			message_type TEXT NOT NULL DEFAULT 'text',
			media_type TEXT,
			filename TEXT,
			url TEXT,
			direct_path TEXT,
			media_key BLOB,
			file_sha256 BLOB,
			file_enc_sha256 BLOB,
			file_length INTEGER,
			caption TEXT,
			edited INTEGER NOT NULL DEFAULT 0,
			edit_timestamp INTEGER NOT NULL DEFAULT 0,
			forwarded INTEGER NOT NULL DEFAULT 0,
			deleted INTEGER NOT NULL DEFAULT 0,
			quoted_id TEXT,
			quoted_text TEXT,
			PRIMARY KEY (id, chat_jid)
		);
		CREATE INDEX IF NOT EXISTS idx_messages_chat_ts ON messages(chat_jid, timestamp);
		CREATE INDEX IF NOT EXISTS idx_messages_chat_sender ON messages(chat_jid, sender);
		CREATE INDEX IF NOT EXISTS idx_messages_sender ON messages(sender);
		CREATE INDEX IF NOT EXISTS idx_messages_ts ON messages(timestamp);
		CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
			content, message_id UNINDEXED, chat_jid UNINDEXED
		);
	`)
	if err != nil {
		return err
	}
	// One-time normalization: strip linked-device suffixes (":28") from stored
	// sender/contact JIDs so phone-based sender filters keep matching.
	_, err = s.db.Exec(`
		UPDATE messages SET sender =
			substr(sender, 1, instr(sender, ':') - 1) || substr(sender, instr(sender, '@'))
		WHERE sender LIKE '%:%@%';
		UPDATE contacts SET jid =
			substr(jid, 1, instr(jid, ':') - 1) || substr(jid, instr(jid, '@'))
		WHERE jid LIKE '%:%@%';
	`)
	return err
}

func (s *Store) Close() error { return s.db.Close() }

// UpsertChat records the chat and its most recent activity.
func (s *Store) UpsertChat(ctx context.Context, jid, name string, ts int64) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO chats (jid, name, last_message_time) VALUES (?, ?, ?)
		ON CONFLICT(jid) DO UPDATE SET
			name = CASE WHEN excluded.name != '' THEN excluded.name ELSE chats.name END,
			last_message_time = MAX(chats.last_message_time, excluded.last_message_time)
	`, jid, name, ts)
	return err
}

// UpsertContact records the display name for a JID.
func (s *Store) UpsertContact(ctx context.Context, jid, name string) error {
	if jid == "" || name == "" {
		return nil
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO contacts (jid, name, updated) VALUES (?, ?, ?)
		ON CONFLICT(jid) DO UPDATE SET
			name = CASE WHEN excluded.name != '' THEN excluded.name ELSE contacts.name END,
			updated = excluded.updated
	`, jid, name, time.Now().Unix())
	return err
}

// StoreMessage inserts or updates a message row and keeps the FTS index in
// sync. Reactions, polls, edits, captions, outgoing and forwarded messages are
// all stored instead of being dropped.
func (s *Store) StoreMessage(ctx context.Context, m *MsgRow) error {
	if m.Content == "" && m.Caption == "" && m.MediaType == "" &&
		m.MessageType != "reaction" && m.MessageType != "poll" {
		return nil
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO messages (`+insertCols+`) VALUES
		(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id, chat_jid) DO UPDATE SET
			content = excluded.content,
			message_type = excluded.message_type,
			media_type = excluded.media_type,
			filename = excluded.filename,
			url = excluded.url,
			direct_path = excluded.direct_path,
			media_key = excluded.media_key,
			file_sha256 = excluded.file_sha256,
			file_enc_sha256 = excluded.file_enc_sha256,
			file_length = excluded.file_length,
			caption = excluded.caption,
			edited = excluded.edited,
			edit_timestamp = excluded.edit_timestamp,
			forwarded = excluded.forwarded,
			quoted_id = excluded.quoted_id,
			quoted_text = excluded.quoted_text
	`, m.ID, m.ChatJID, m.Sender, m.Content, m.Timestamp, boolInt(m.IsFromMe),
		m.MessageType, m.MediaType, m.Filename, m.URL, m.DirectPath,
		m.MediaKey, m.FileSHA256, m.FileEncSHA, m.FileLength,
		m.Caption, boolInt(m.Edited), m.EditTS, boolInt(m.Forwarded), boolInt(m.Deleted),
		m.QuotedID, m.QuotedText)
	if err != nil {
		return err
	}
	// Keep the FTS index row for this message exact.
	if _, err := s.db.ExecContext(ctx,
		`DELETE FROM messages_fts WHERE message_id = ? AND chat_jid = ?`, m.ID, m.ChatJID); err != nil {
		return err
	}
	if m.Content != "" {
		_, err = s.db.ExecContext(ctx,
			`INSERT INTO messages_fts (content, message_id, chat_jid) VALUES (?, ?, ?)`,
			m.Content, m.ID, m.ChatJID)
	}
	return err
}

// ApplyEdit updates the original message row with new content (message edits).
func (s *Store) ApplyEdit(ctx context.Context, chatJID, id, newContent string, editTS int64) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`UPDATE messages SET content = ?, edited = 1, edit_timestamp = ? WHERE chat_jid = ? AND id = ?`,
		newContent, editTS, chatJID, id)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return false, nil
	}
	if _, err := s.db.ExecContext(ctx,
		`DELETE FROM messages_fts WHERE message_id = ? AND chat_jid = ?`, id, chatJID); err != nil {
		return false, err
	}
	if newContent != "" {
		_, err = s.db.ExecContext(ctx,
			`INSERT INTO messages_fts (content, message_id, chat_jid) VALUES (?, ?, ?)`,
			newContent, id, chatJID)
	}
	return true, err
}

// MarkDeleted flags a message as deleted (revoked by sender or delete-for-me).
func (s *Store) MarkDeleted(ctx context.Context, chatJID, id string, forMe bool) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`UPDATE messages SET deleted = 1, content = '' WHERE chat_jid = ? AND id = ?`,
		chatJID, id)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		s.db.ExecContext(ctx, `DELETE FROM messages_fts WHERE message_id = ? AND chat_jid = ?`, id, chatJID)
	}
	return n > 0, nil
}

// lastMessageJoin: the last message per chat via a rowid subquery instead of a
// timestamp-equality join (which duplicates or drops rows).
const lastMessageJoin = `LEFT JOIN messages m ON m.rowid = (
	SELECT rowid FROM messages WHERE chat_jid = c.jid
	ORDER BY timestamp DESC, rowid DESC LIMIT 1
)`

// ListChats returns chats matching an optional name/JID query.
func (s *Store) ListChats(ctx context.Context, query string, limit, page int, includeLast bool, sortBy string) ([]map[string]any, error) {
	clampPage(&limit, &page)
	q := `SELECT c.jid, c.name, c.last_message_time, m.id, m.content, m.sender, m.is_from_me, m.message_type
		FROM chats c ` + joinIf(includeLast, lastMessageJoin)
	var args []any
	if query != "" {
		q += ` WHERE (c.name LIKE ? OR c.jid LIKE ?)`
		args = append(args, "%"+query+"%", "%"+query+"%")
	}
	if sortBy == "name" {
		q += ` ORDER BY c.name COLLATE NOCASE ASC`
	} else {
		q += ` ORDER BY c.last_message_time DESC`
	}
	q += ` LIMIT ? OFFSET ?`
	args = append(args, limit, page*limit)

	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []map[string]any
	for rows.Next() {
		var jid, name string
		var lastTS int64
		var msgID, msgContent, msgSender, msgType sql.NullString
		var isFromMe sql.NullBool
		if err := rows.Scan(&jid, &name, &lastTS, &msgID, &msgContent, &msgSender, &isFromMe, &msgType); err != nil {
			return nil, err
		}
		chat := map[string]any{
			"jid":               jid,
			"name":              name,
			"last_message_time": isoTime(lastTS),
		}
		if includeLast && msgID.Valid && msgID.String != "" {
			chat["last_message"] = map[string]any{
				"id":           msgID.String,
				"content":      msgContent.String,
				"sender":       msgSender.String,
				"is_from_me":   isFromMe.Bool,
				"message_type": msgType.String,
				"timestamp":    isoTime(lastTS),
			}
		}
		out = append(out, chat)
	}
	return out, rows.Err()
}

// GetChat returns a single chat by JID.
func (s *Store) GetChat(ctx context.Context, chatJID string, includeLast bool) (map[string]any, error) {
	q := `SELECT c.jid, c.name, c.last_message_time, m.id, m.content, m.sender, m.is_from_me, m.message_type
		FROM chats c ` + lastMessageJoin + ` WHERE c.jid = ?`
	var jid, name string
	var lastTS int64
	var msgID, msgContent, msgSender, msgType sql.NullString
	var isFromMe sql.NullBool
	err := s.db.QueryRowContext(ctx, q, chatJID).
		Scan(&jid, &name, &lastTS, &msgID, &msgContent, &msgSender, &isFromMe, &msgType)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	chat := map[string]any{
		"jid":               jid,
		"name":              name,
		"last_message_time": isoTime(lastTS),
	}
	if includeLast && msgID.Valid && msgID.String != "" {
		chat["last_message"] = map[string]any{
			"id":           msgID.String,
			"content":      msgContent.String,
			"sender":       msgSender.String,
			"is_from_me":   isFromMe.Bool,
			"message_type": msgType.String,
			"timestamp":    isoTime(lastTS),
		}
	}
	return chat, nil
}

// GetChatName returns the stored display name of a chat.
func (s *Store) GetChatName(ctx context.Context, chatJID string) string {
	var name string
	if err := s.db.QueryRowContext(ctx, `SELECT name FROM chats WHERE jid = ?`, chatJID).Scan(&name); err != nil {
		return ""
	}
	return name
}

// SearchContacts finds contacts by name or phone/JID substring.
func (s *Store) SearchContacts(ctx context.Context, query string) ([]map[string]any, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT jid, name FROM contacts
		WHERE (name LIKE ? OR jid LIKE ?) AND jid NOT LIKE '%@g.us'
		ORDER BY name COLLATE NOCASE, jid LIMIT 50`,
		"%"+query+"%", "%"+query+"%")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []map[string]any
	for rows.Next() {
		var jid, name string
		if err := rows.Scan(&jid, &name); err != nil {
			return nil, err
		}
		phone := jid
		if at := strings.IndexByte(jid, '@'); at > 0 {
			phone = jid[:at]
		}
		out = append(out, map[string]any{"phone_number": phone, "name": name, "jid": jid})
	}
	return out, rows.Err()
}

// GetContactChats lists chats involving a contact: their direct chat plus any
// group where they have sent a message.
func (s *Store) GetContactChats(ctx context.Context, jid string, limit, page int) ([]map[string]any, error) {
	clampPage(&limit, &page)
	user := jidUserPart(jid)
	rows, err := s.db.QueryContext(ctx, `
		SELECT c.jid, c.name, c.last_message_time, m.id, m.content, m.sender, m.is_from_me, m.message_type
		FROM chats c `+lastMessageJoin+`
		WHERE c.jid = ? OR EXISTS (
			SELECT 1 FROM messages mm WHERE mm.chat_jid = c.jid AND mm.sender LIKE ? || '@%'
		)
		ORDER BY c.last_message_time DESC LIMIT ? OFFSET ?`,
		jid, user, limit, page*limit)
	if err != nil {
		return nil, err
	}
	return scanChatRows(rows)
}

// GetLastInteraction returns the most recent message in the direct chat with a
// contact or the most recent message they sent anywhere.
func (s *Store) GetLastInteraction(ctx context.Context, jid string) (*MsgRow, error) {
	user := jidUserPart(jid)
	chat := jid
	if !strings.Contains(jid, "@") {
		chat = user + "@" + "s.whatsapp.net"
	}
	row := s.db.QueryRowContext(ctx, `
		SELECT `+msgCols+` FROM messages
		WHERE chat_jid = ? OR sender LIKE ? || '@%'
		ORDER BY timestamp DESC, rowid DESC LIMIT 1`, chat, user)
	return scanMsgRow(row)
}

// ListMessages returns messages matching filters, newest first.
func (s *Store) ListMessages(ctx context.Context, after, before, sender, chatJID, query string, limit, page int) ([]*MsgRow, error) {
	clampPage(&limit, &page)
	var where []string
	var args []any

	if after != "" {
		ts, err := parseISO(after)
		if err != nil {
			return nil, err
		}
		where = append(where, `timestamp > ?`)
		args = append(args, ts)
	}
	if before != "" {
		ts, err := parseISO(before)
		if err != nil {
			return nil, err
		}
		where = append(where, `timestamp < ?`)
		args = append(args, ts)
	}
	if sender != "" {
		if strings.Contains(sender, "@") {
			where = append(where, `sender = ?`)
			args = append(args, strings.ToLower(sender))
		} else {
			where = append(where, `sender LIKE ? || '@%'`)
			args = append(args, sender)
		}
	}
	if chatJID != "" {
		where = append(where, `chat_jid = ?`)
		args = append(args, chatJID)
	}

	if query != "" {
		if ftsQuery := sanitizeFTS(query); ftsQuery != "" {
			// FTS5-backed content search. Placeholder order: MATCH arg first,
			// then the regular filter args.
			q := `SELECT ` + msgCols + ` FROM messages
				JOIN messages_fts f ON f.message_id = messages.id AND f.chat_jid = messages.chat_jid
				WHERE messages_fts MATCH ?`
			ftsArgs := []any{ftsQuery}
			ftsArgs = append(ftsArgs, args...)
			if len(where) > 0 {
				q += ` AND ` + strings.Join(where, " AND ")
			}
			q += ` ORDER BY messages.timestamp DESC LIMIT ? OFFSET ?`
			ftsArgs = append(ftsArgs, limit, page*limit)
			rows, err := s.db.QueryContext(ctx, q, ftsArgs...)
			if err == nil {
				defer rows.Close()
				return scanMsgRows(rows)
			}
			// fall through to LIKE on FTS error
		}
		where = append(where, `content LIKE ?`)
		args = append(args, "%"+query+"%")
	}

	q := `SELECT ` + msgCols + ` FROM messages`
	if len(where) > 0 {
		q += ` WHERE ` + strings.Join(where, " AND ")
	}
	q += ` ORDER BY timestamp DESC LIMIT ? OFFSET ?`
	args = append(args, limit, page*limit)
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMsgRows(rows)
}

// ListDigestMessages returns non-deleted, non-empty messages from one chat in
// chronological order. It is used by the offline digest MCP surface.
func (s *Store) ListDigestMessages(ctx context.Context, chatJID, after, before, query string, limit, page int) ([]*MsgRow, error) {
	if limit < 1 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	if page < 0 {
		page = 0
	}
	where := []string{
		`chat_jid = ?`,
		`deleted = 0`,
		`(TRIM(content) != '' OR TRIM(COALESCE(caption, '')) != '' OR COALESCE(media_type, '') != '')`,
	}
	args := []any{chatJID}
	if after != "" {
		ts, err := parseISO(after)
		if err != nil {
			return nil, err
		}
		where = append(where, `timestamp > ?`)
		args = append(args, ts)
	}
	if before != "" {
		ts, err := parseISO(before)
		if err != nil {
			return nil, err
		}
		where = append(where, `timestamp < ?`)
		args = append(args, ts)
	}
	if query != "" {
		where = append(where, `(content LIKE ? OR COALESCE(caption, '') LIKE ?)`)
		args = append(args, "%"+query+"%", "%"+query+"%")
	}
	q := `SELECT ` + msgCols + ` FROM messages WHERE ` + strings.Join(where, " AND ") +
		` ORDER BY timestamp ASC, rowid ASC LIMIT ? OFFSET ?`
	args = append(args, limit, page*limit)
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMsgRows(rows)
}

// ChatStats returns the stored message count and latest timestamp for a chat.
func (s *Store) ChatStats(ctx context.Context, chatJID string) (int, int64, error) {
	var count int
	var latest int64
	err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*), COALESCE(MAX(timestamp), 0) FROM messages WHERE chat_jid = ? AND deleted = 0`,
		chatJID).Scan(&count, &latest)
	return count, latest, err
}

// GetMessagesAround returns messages immediately before or after a timestamp
// within a chat (used for message context).
func (s *Store) GetMessagesAround(ctx context.Context, chatJID string, ts int64, before bool, limit int) ([]*MsgRow, error) {
	cmp := `timestamp > ?`
	order := `timestamp ASC`
	if before {
		cmp = `timestamp < ?`
		order = `timestamp DESC`
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+msgCols+` FROM messages
		WHERE chat_jid = ? AND `+cmp+`
		ORDER BY `+order+` LIMIT ?`, chatJID, ts, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMsgRows(rows)
}

// GetMessage fetches a single message.
func (s *Store) GetMessage(ctx context.Context, chatJID, id string) (*MsgRow, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT `+msgCols+` FROM messages WHERE chat_jid = ? AND id = ?`, chatJID, id)
	return scanMsgRow(row)
}

// GetMessageFlexible looks up a message by id accepting either the exact chat
// JID or any stored chat form for that user (PN vs LID chat addressing), then
// falls back to an id-only match (message ids are effectively unique).
func (s *Store) GetMessageFlexible(ctx context.Context, chatJID, user, id string) (*MsgRow, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT `+msgCols+` FROM messages WHERE id = ? AND (chat_jid = ? OR chat_jid LIKE ? || '@%')`,
		id, chatJID, user)
	m, err := scanMsgRow(row)
	if err != nil || m != nil {
		return m, err
	}
	row = s.db.QueryRowContext(ctx,
		`SELECT `+msgCols+` FROM messages WHERE id = ? LIMIT 1`, id)
	return scanMsgRow(row)
}

// GetMediaInfo fetches the media fields of a message.
func (s *Store) GetMediaInfo(ctx context.Context, chatJID, id string) (*MsgRow, error) {
	return s.GetMessage(ctx, chatJID, id)
}

// GetSenderName looks up a contact display name by full JID.
func (s *Store) GetSenderName(ctx context.Context, senderJID string) string {
	var name string
	if err := s.db.QueryRowContext(ctx, `SELECT name FROM contacts WHERE jid = ?`, senderJID).Scan(&name); err != nil {
		return ""
	}
	return name
}

func scanMsgRows(rows *sql.Rows) ([]*MsgRow, error) {
	var out []*MsgRow
	for rows.Next() {
		var m MsgRow
		var isFromMe, edited, forwarded, deleted int
		err := rows.Scan(&m.ID, &m.ChatJID, &m.Sender, &m.Content, &m.Timestamp, &isFromMe,
			&m.MessageType, &m.MediaType, &m.Filename, &m.URL, &m.DirectPath,
			&m.MediaKey, &m.FileSHA256, &m.FileEncSHA, &m.FileLength,
			&m.Caption, &edited, &m.EditTS, &forwarded, &deleted, &m.QuotedID, &m.QuotedText,
			&m.SenderName)
		if err != nil {
			return nil, err
		}
		m.IsFromMe = isFromMe == 1
		m.Edited = edited == 1
		m.Forwarded = forwarded == 1
		m.Deleted = deleted == 1
		out = append(out, &m)
	}
	return out, rows.Err()
}

func scanMsgRow(row *sql.Row) (*MsgRow, error) {
	var m MsgRow
	var isFromMe, edited, forwarded, deleted int
	err := row.Scan(&m.ID, &m.ChatJID, &m.Sender, &m.Content, &m.Timestamp, &isFromMe,
		&m.MessageType, &m.MediaType, &m.Filename, &m.URL, &m.DirectPath,
		&m.MediaKey, &m.FileSHA256, &m.FileEncSHA, &m.FileLength,
		&m.Caption, &edited, &m.EditTS, &forwarded, &deleted, &m.QuotedID, &m.QuotedText,
		&m.SenderName)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	m.IsFromMe = isFromMe == 1
	m.Edited = edited == 1
	m.Forwarded = forwarded == 1
	m.Deleted = deleted == 1
	return &m, nil
}

func scanChatRows(rows *sql.Rows) ([]map[string]any, error) {
	var out []map[string]any
	for rows.Next() {
		var jid, name string
		var lastTS int64
		var msgID, msgContent, msgSender, msgType sql.NullString
		var isFromMe sql.NullBool
		if err := rows.Scan(&jid, &name, &lastTS, &msgID, &msgContent, &msgSender, &isFromMe, &msgType); err != nil {
			return nil, err
		}
		chat := map[string]any{
			"jid":               jid,
			"name":              name,
			"last_message_time": isoTime(lastTS),
		}
		if msgID.Valid && msgID.String != "" {
			chat["last_message"] = map[string]any{
				"id":           msgID.String,
				"content":      msgContent.String,
				"sender":       msgSender.String,
				"is_from_me":   isFromMe.Bool,
				"message_type": msgType.String,
				"timestamp":    isoTime(lastTS),
			}
		}
		out = append(out, chat)
	}
	return out, rows.Err()
}

// --- helpers ---

// mkdirPrivate creates a directory with owner-only permissions (0700). The
// store contains message history and WhatsApp session keys.
func mkdirPrivate(dir string) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	return os.Chmod(dir, 0700) // tighten if the dir already existed
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func joinIf(cond bool, s string) string {
	if cond {
		return s
	}
	return ""
}

func clampPage(limit, page *int) {
	if *limit < 1 {
		*limit = 20
	}
	if *limit > 200 {
		*limit = 200
	}
	if *page < 0 {
		*page = 0
	}
}

func jidUserPart(jid string) string {
	if at := strings.IndexByte(jid, '@'); at > 0 {
		return jid[:at]
	}
	return jid
}

var ftsSanitizer = regexp.MustCompile(`[^\p{L}\p{N}\s]`)

// sanitizeFTS strips FTS5 operators and builds a quoted prefix query.
func sanitizeFTS(q string) string {
	cleaned := ftsSanitizer.ReplaceAllString(q, " ")
	var tokens []string
	for _, tok := range strings.Fields(cleaned) {
		if tok != "" {
			tokens = append(tokens, `"`+tok+`"*`)
		}
	}
	return strings.Join(tokens, " ")
}

// isoTime formats unix seconds as an RFC3339 UTC timestamp.
func isoTime(ts int64) string {
	if ts == 0 {
		return ""
	}
	return time.Unix(ts, 0).UTC().Format(time.RFC3339)
}

// parseISO parses an ISO-8601 timestamp into unix seconds.
func parseISO(s string) (int64, error) {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return 0, fmt.Errorf("invalid ISO-8601 timestamp %q: %v", s, err)
	}
	return t.Unix(), nil
}
