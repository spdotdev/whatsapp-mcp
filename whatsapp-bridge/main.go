package main

import (
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"fmt"
	waHistorySyncProto "go.mau.fi/whatsmeow/proto/waHistorySync"
	"math"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/mdp/qrterminal"

	"bytes"

	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// mediaRetryChans routes an *events.MediaRetry response back to the
// downloadMedia call that requested it (keyed by message ID). WhatsApp's
// media-retry protocol is inherently async: SendMediaRetryReceipt asks the
// sending phone to re-upload, and the answer arrives later as its own event.
var mediaRetryChans sync.Map // messageID string -> chan *events.MediaRetry

// Message represents a chat message for our client
type Message struct {
	Time      time.Time
	Sender    string
	Content   string
	IsFromMe  bool
	MediaType string
	Filename  string
}

// Database handler for storing message history
type MessageStore struct {
	db *sql.DB
}

// Initialize message store at the default location
func NewMessageStore() (*MessageStore, error) {
	if err := os.MkdirAll("store", 0755); err != nil {
		return nil, fmt.Errorf("failed to create store directory: %v", err)
	}
	return newMessageStoreAt("store/messages.db")
}

// newMessageStoreAt opens (and migrates) the message DB at an explicit path. Used by tests.
func newMessageStoreAt(path string) (*MessageStore, error) {
	db, err := sql.Open("sqlite3", "file:"+path+"?_foreign_keys=on")
	if err != nil {
		return nil, fmt.Errorf("failed to open message database: %v", err)
	}

	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS chats (
			jid TEXT PRIMARY KEY,
			name TEXT,
			last_message_time TIMESTAMP
		);

		CREATE TABLE IF NOT EXISTS messages (
			id TEXT,
			chat_jid TEXT,
			sender TEXT,
			content TEXT,
			timestamp TIMESTAMP,
			is_from_me BOOLEAN,
			media_type TEXT,
			filename TEXT,
			url TEXT,
			media_key BLOB,
			file_sha256 BLOB,
			file_enc_sha256 BLOB,
			file_length INTEGER,
			PRIMARY KEY (id, chat_jid),
			FOREIGN KEY (chat_jid) REFERENCES chats(jid)
		);

		CREATE TABLE IF NOT EXISTS calls (
			id TEXT PRIMARY KEY,
			chat_jid TEXT,
			caller TEXT,
			call_type TEXT,
			direction TEXT,
			status TEXT,
			start_time TIMESTAMP,
			accept_time TIMESTAMP,
			end_time TIMESTAMP,
			duration_seconds INTEGER
		);
	` + reactionsSchema + chatTwinsSchema)
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to create tables: %v", err)
	}
	if err := migrateMediaArchive(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to add the media archive columns: %v", err)
	}

	return &MessageStore{db: db}, nil
}

// Close the database connection
func (store *MessageStore) Close() error {
	return store.db.Close()
}

// Store a chat in the database
func (store *MessageStore) StoreChat(jid, name string, lastMessageTime time.Time) error {
	_, err := store.db.Exec(
		// An upsert that never moves the chat's last message time back: older history
		// asked from the phone on demand must not reorder the chat list.
		`INSERT INTO chats (jid, name, last_message_time) VALUES (?, ?, ?)
		ON CONFLICT(jid) DO UPDATE SET name = excluded.name,
			last_message_time = CASE WHEN last_message_time IS NULL OR excluded.last_message_time > last_message_time
				THEN excluded.last_message_time ELSE last_message_time END`,
		jid, name, lastMessageTime,
	)
	return err
}

// Store a message in the database
func (store *MessageStore) StoreMessage(id, chatJID, sender, content string, timestamp time.Time, isFromMe bool,
	mediaType, filename, url string, mediaKey, fileSHA256, fileEncSHA256 []byte, fileLength uint64) error {
	// Only store if there's actual content or media
	if content == "" && mediaType == "" {
		return nil
	}

	if len(mediaKey) > 0 {
		// The phone's copy of a message can carry another file key than the one stored
		// (seen after the phone uploads an old file again). The old values are kept.
		_, _ = store.db.Exec(
			`INSERT INTO media_key_history (id, chat_jid, media_key, file_sha256, file_enc_sha256, direct_path, replaced_at)
			SELECT id, chat_jid, media_key, file_sha256, file_enc_sha256, direct_path, ? FROM messages
			WHERE id = ? AND chat_jid = ? AND length(media_key) > 0 AND media_key <> ?`,
			time.Now().UTC(), id, chatJID, mediaKey)
	}
	_, err := store.db.Exec(
		// An upsert, not INSERT OR REPLACE: a message that comes in again (history sync)
		// must keep its archive columns (where its file is stored), and media details
		// that the second copy lacks must not be wiped.
		`INSERT INTO messages
		(id, chat_jid, sender, content, timestamp, is_from_me, media_type, filename, url, media_key, file_sha256, file_enc_sha256, file_length)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id, chat_jid) DO UPDATE SET
			sender = excluded.sender, content = excluded.content, timestamp = excluded.timestamp, is_from_me = excluded.is_from_me,
			media_type = CASE WHEN excluded.media_type <> '' THEN excluded.media_type ELSE media_type END,
			filename = CASE WHEN excluded.filename <> '' THEN excluded.filename ELSE filename END,
			url = CASE WHEN excluded.url <> '' THEN excluded.url ELSE url END,
			media_key = CASE WHEN length(excluded.media_key) > 0 THEN excluded.media_key ELSE media_key END,
			file_sha256 = CASE WHEN length(excluded.file_sha256) > 0 THEN excluded.file_sha256 ELSE file_sha256 END,
			file_enc_sha256 = CASE WHEN length(excluded.file_enc_sha256) > 0 THEN excluded.file_enc_sha256 ELSE file_enc_sha256 END,
			file_length = CASE WHEN excluded.file_length > 0 THEN excluded.file_length ELSE file_length END`,
		id, chatJID, sender, content, timestamp, isFromMe, mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength,
	)
	return err
}

// Get messages from a chat
func (store *MessageStore) GetMessages(chatJID string, limit int) ([]Message, error) {
	rows, err := store.db.Query(
		"SELECT sender, content, timestamp, is_from_me, media_type, filename FROM messages WHERE chat_jid = ? ORDER BY timestamp DESC LIMIT ?",
		chatJID, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var messages []Message
	for rows.Next() {
		var msg Message
		var timestamp time.Time
		err := rows.Scan(&msg.Sender, &msg.Content, &timestamp, &msg.IsFromMe, &msg.MediaType, &msg.Filename)
		if err != nil {
			return nil, err
		}
		msg.Time = timestamp
		messages = append(messages, msg)
	}

	return messages, nil
}

// Get all chats
func (store *MessageStore) GetChats() (map[string]time.Time, error) {
	rows, err := store.db.Query("SELECT jid, last_message_time FROM chats ORDER BY last_message_time DESC")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	chats := make(map[string]time.Time)
	for rows.Next() {
		var jid string
		var lastMessageTime time.Time
		err := rows.Scan(&jid, &lastMessageTime)
		if err != nil {
			return nil, err
		}
		chats[jid] = lastMessageTime
	}

	return chats, nil
}

// Call represents a WhatsApp voice/video call event
type Call struct {
	ID              string
	ChatJID         string
	Caller          string
	CallType        string
	Direction       string
	Status          string
	StartTime       time.Time
	AcceptTime      *time.Time
	EndTime         *time.Time
	DurationSeconds int
}

// terminateStatus maps a call's answered-state + whatsmeow terminate reason to a status.
func terminateStatus(answered bool, reason string) string {
	if answered {
		return "answered"
	}
	switch reason {
	case "reject", "rejected":
		return "rejected"
	default: // "timeout", "", or anything else => never connected
		return "missed"
	}
}

// callDurationSeconds returns talk time in seconds, or 0 if not answered / negative.
func callDurationSeconds(accept, end *time.Time) int {
	if accept == nil || end == nil {
		return 0
	}
	d := int(end.Sub(*accept).Seconds())
	if d < 0 {
		return 0
	}
	return d
}

// callOfferType inspects the raw call-offer node to determine whether the
// call includes video. WhatsApp signals 1:1 video offers by including a
// child node with tag "video" inside the offer payload.
func callOfferType(data *waBinary.Node) string {
	if data == nil {
		return "voice"
	}
	for _, child := range data.GetChildren() {
		if child.Tag == "video" {
			return "video"
		}
	}
	return "voice"
}

// RecordCallOffer inserts a ringing call (idempotent on call id).
func (store *MessageStore) RecordCallOffer(id, chatJID, caller, callType, direction string, start time.Time) error {
	_, err := store.db.Exec(
		`INSERT OR IGNORE INTO calls (id, chat_jid, caller, call_type, direction, status, start_time, duration_seconds)
		 VALUES (?, ?, ?, ?, ?, 'ringing', ?, 0)`,
		id, chatJID, caller, callType, direction, start,
	)
	return err
}

// RecordCallAccept marks a call answered.
func (store *MessageStore) RecordCallAccept(id string, accept time.Time) error {
	_, err := store.db.Exec(
		`UPDATE calls SET status = 'answered', accept_time = ? WHERE id = ?`,
		accept, id,
	)
	return err
}

// RecordCallTerminate finalizes a call: sets end time, computes status + duration.
func (store *MessageStore) RecordCallTerminate(id string, end time.Time, reason string) error {
	var accept sql.NullTime
	err := store.db.QueryRow(`SELECT accept_time FROM calls WHERE id = ?`, id).Scan(&accept)
	if err == sql.ErrNoRows {
		// Terminate seen without an offer (e.g. bridge connected mid-call): insert a minimal row.
		_, err = store.db.Exec(
			`INSERT OR IGNORE INTO calls (id, chat_jid, caller, call_type, direction, status, start_time, end_time, duration_seconds)
			 VALUES (?, '', '', 'voice', 'unknown', ?, ?, ?, 0)`,
			id, terminateStatus(false, reason), end, end,
		)
		return err
	} else if err != nil {
		return err
	}

	var acceptPtr *time.Time
	if accept.Valid {
		acceptPtr = &accept.Time
	}
	status := terminateStatus(accept.Valid, reason)
	dur := callDurationSeconds(acceptPtr, &end)
	_, err = store.db.Exec(
		`UPDATE calls SET status = ?, end_time = ?, duration_seconds = ? WHERE id = ?`,
		status, end, dur, id,
	)
	return err
}

// GetCalls returns calls for a chat (most recent first).
func (store *MessageStore) GetCalls(chatJID string, limit int) ([]Call, error) {
	rows, err := store.db.Query(
		`SELECT id, chat_jid, caller, call_type, direction, status, start_time, accept_time, end_time, duration_seconds
		 FROM calls WHERE chat_jid = ? ORDER BY start_time DESC LIMIT ?`,
		chatJID, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var calls []Call
	for rows.Next() {
		var c Call
		var accept, end sql.NullTime
		if err := rows.Scan(&c.ID, &c.ChatJID, &c.Caller, &c.CallType, &c.Direction, &c.Status,
			&c.StartTime, &accept, &end, &c.DurationSeconds); err != nil {
			return nil, err
		}
		if accept.Valid {
			c.AcceptTime = &accept.Time
		}
		if end.Valid {
			c.EndTime = &end.Time
		}
		calls = append(calls, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return calls, nil
}

// ---- JSON response types for the read API ----

// ChatJSON mirrors the Python Chat dataclass shape.
type ChatJSON struct {
	JID             string  `json:"jid"`
	Name            *string `json:"name"`
	LastMessageTime *string `json:"last_message_time"`
	LastMessage     *string `json:"last_message"`
	LastSender      *string `json:"last_sender"`
	LastIsFromMe    *bool   `json:"last_is_from_me"`
}

// ContactJSON mirrors the Python Contact dataclass shape (jid/name only;
// phone_number is derived client-side from jid, same as before).
type ContactJSON struct {
	JID  string  `json:"jid"`
	Name *string `json:"name"`
}

// MessageJSON mirrors the Python Message dataclass shape.
type MessageJSON struct {
	Timestamp string         `json:"timestamp"`
	Sender    string         `json:"sender"`
	ChatName  *string        `json:"chat_name"`
	Content   string         `json:"content"`
	IsFromMe  bool           `json:"is_from_me"`
	ChatJID   string         `json:"chat_jid"`
	ID        string         `json:"id"`
	MediaType *string        `json:"media_type"`
	Reactions []ReactionJSON `json:"reactions,omitempty"`
}

// MessageContextJSON mirrors the Python MessageContext dataclass shape.
type MessageContextJSON struct {
	Message MessageJSON   `json:"message"`
	Before  []MessageJSON `json:"before"`
	After   []MessageJSON `json:"after"`
}

// CallJSON mirrors the Python Call dataclass shape.
type CallJSON struct {
	ID              string  `json:"id"`
	ChatJID         string  `json:"chat_jid"`
	Caller          string  `json:"caller"`
	CallType        string  `json:"call_type"`
	Direction       string  `json:"direction"`
	Status          string  `json:"status"`
	StartTime       string  `json:"start_time"`
	EndTime         *string `json:"end_time"`
	DurationSeconds int     `json:"duration_seconds"`
}

// timeStr formats a time.Time the same way sqlite3 already stores/returns it
// (space-separated, no offset) so Python's datetime.fromisoformat parses it
// identically to how it parsed raw sqlite TEXT values before this refactor.
func timeStr(t time.Time) string {
	return t.Format("2006-01-02 15:04:05")
}

// ListChats mirrors whatsapp.py's list_chats query exactly.
func (store *MessageStore) ListChats(query string, limit, page int, includeLastMessage bool, sortBy string) ([]ChatJSON, error) {
	sb := strings.Builder{}
	// A private chat stored under both its ids is one line: the id that was used last. A
	// name known for only one of the two is used for both.
	sb.WriteString(`SELECT chats.jid, ` + chatNameSQL + ` AS shown_name, chats.last_message_time, `)
	if includeLastMessage {
		sb.WriteString(`messages.content as last_message, messages.sender as last_sender, messages.is_from_me as last_is_from_me FROM chats`)
		sb.WriteString(` LEFT JOIN messages ON chats.jid = messages.chat_jid AND chats.last_message_time = messages.timestamp`)
	} else {
		sb.WriteString(`NULL as last_message, NULL as last_sender, NULL as last_is_from_me FROM chats`)
	}
	sb.WriteString(chatTwinJoinSQL + ` WHERE ` + chatIsNewestSQL)
	var params []interface{}
	if query != "" {
		sb.WriteString(` AND (LOWER(chats.name) LIKE LOWER(?) OR chats.jid LIKE ? OR LOWER(twin_chat.name) LIKE LOWER(?) OR twin_chat.jid LIKE ?)`)
		pattern := "%" + query + "%"
		params = append(params, pattern, pattern, pattern, pattern)
	}
	// Two messages in the chat's last second would otherwise give the chat two lines.
	sb.WriteString(" GROUP BY chats.jid")
	orderBy := "chats.last_message_time DESC"
	if sortBy != "last_active" {
		orderBy = "shown_name"
	}
	sb.WriteString(" ORDER BY " + orderBy)
	sb.WriteString(" LIMIT ? OFFSET ?")
	offset := page * limit
	params = append(params, limit, offset)

	rows, err := store.db.Query(sb.String(), params...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanChats(rows)
}

func scanChats(rows *sql.Rows) ([]ChatJSON, error) {
	var result []ChatJSON
	for rows.Next() {
		var jid string
		var name sql.NullString
		var lastMessageTime sql.NullTime
		var lastMessage, lastSender sql.NullString
		var lastIsFromMe sql.NullBool
		if err := rows.Scan(&jid, &name, &lastMessageTime, &lastMessage, &lastSender, &lastIsFromMe); err != nil {
			return nil, err
		}
		c := ChatJSON{JID: jid}
		if name.Valid {
			n := name.String
			c.Name = &n
		}
		if lastMessageTime.Valid {
			t := timeStr(lastMessageTime.Time)
			c.LastMessageTime = &t
		}
		if lastMessage.Valid {
			m := lastMessage.String
			c.LastMessage = &m
		}
		if lastSender.Valid {
			s := lastSender.String
			c.LastSender = &s
		}
		if lastIsFromMe.Valid {
			b := lastIsFromMe.Bool
			c.LastIsFromMe = &b
		}
		result = append(result, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

// Both ids of a private chat read as one (chat_twins.go).
const (
	chatTwinJoinSQL = ` LEFT JOIN chat_twins ON chat_twins.jid = chats.jid LEFT JOIN chats AS twin_chat ON twin_chat.jid = chat_twins.twin`
	chatIsNewestSQL = `(twin_chat.jid IS NULL OR chats.last_message_time > twin_chat.last_message_time
		OR (chats.last_message_time IS twin_chat.last_message_time AND chats.jid < twin_chat.jid)
		OR (twin_chat.last_message_time IS NULL AND chats.last_message_time IS NOT NULL))`
	// A chat without a real name carries the person's number as its name.
	chatNameSQL = `CASE WHEN COALESCE(twin_chat.name, '') <> '' AND COALESCE(chats.name, '') NOT GLOB '*[^0-9]*'
		THEN twin_chat.name ELSE chats.name END`
)

// GetChat returns one chat by either of its ids.
func (store *MessageStore) GetChat(jid string, includeLastMessage bool) (*ChatJSON, error) {
	id, twin := store.bothIDs(jid)
	q := `SELECT chats.jid, ` + chatNameSQL + `, chats.last_message_time, `
	if includeLastMessage {
		q += `messages.content as last_message, messages.sender as last_sender, messages.is_from_me as last_is_from_me FROM chats`
		q += ` LEFT JOIN messages ON chats.jid = messages.chat_jid AND chats.last_message_time = messages.timestamp`
	} else {
		q += `NULL as last_message, NULL as last_sender, NULL as last_is_from_me FROM chats`
	}
	q += chatTwinJoinSQL + ` WHERE chats.jid IN (?, ?) AND ` + chatIsNewestSQL
	rows, err := store.db.Query(q, id, twin)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	chats, err := scanChats(rows)
	if err != nil {
		return nil, err
	}
	if len(chats) == 0 {
		return nil, nil
	}
	chats[0].JID = jid // the id that was asked for, also when the other one is newer
	return &chats[0], nil
}

// GetDirectChatByContact mirrors whatsapp.py's get_direct_chat_by_contact query exactly.
func (store *MessageStore) GetDirectChatByContact(phone string) (*ChatJSON, error) {
	rows, err := store.db.Query(`
		SELECT c.jid, c.name, c.last_message_time, m.content as last_message, m.sender as last_sender, m.is_from_me as last_is_from_me
		FROM chats c
		LEFT JOIN messages m ON c.jid = m.chat_jid AND c.last_message_time = m.timestamp
		LEFT JOIN chat_twins ON chat_twins.jid = c.jid
		WHERE (c.jid LIKE ? OR chat_twins.twin LIKE ?) AND c.jid NOT LIKE '%@g.us'
		ORDER BY c.last_message_time DESC
		LIMIT 1`, "%"+phone+"%", "%"+phone+"%")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	chats, err := scanChats(rows)
	if err != nil {
		return nil, err
	}
	if len(chats) == 0 {
		return nil, nil
	}
	return &chats[0], nil
}

// SearchContacts mirrors whatsapp.py's search_contacts query exactly.
func (store *MessageStore) SearchContacts(query string) ([]ContactJSON, error) {
	pattern := "%" + query + "%"
	rows, err := store.db.Query(`
		SELECT DISTINCT jid, name FROM chats
		WHERE (LOWER(name) LIKE LOWER(?) OR LOWER(jid) LIKE LOWER(?))
		AND jid NOT LIKE '%@g.us'
		ORDER BY name, jid
		LIMIT 50`, pattern, pattern)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []ContactJSON
	for rows.Next() {
		var jid string
		var name sql.NullString
		if err := rows.Scan(&jid, &name); err != nil {
			return nil, err
		}
		c := ContactJSON{JID: jid}
		if name.Valid {
			n := name.String
			c.Name = &n
		}
		result = append(result, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

// GetContactChats mirrors whatsapp.py's get_contact_chats query exactly.
func (store *MessageStore) GetContactChats(jid string, limit, page int) ([]ChatJSON, error) {
	id, twin := store.bothIDs(jid)
	rows, err := store.db.Query(`
		SELECT DISTINCT c.jid, c.name, c.last_message_time, m.content as last_message, m.sender as last_sender, m.is_from_me as last_is_from_me
		FROM chats c
		JOIN messages m ON c.jid = m.chat_jid
		WHERE m.sender IN (?, ?) OR c.jid IN (?, ?)
		ORDER BY c.last_message_time DESC
		LIMIT ? OFFSET ?`, id, twin, id, twin, limit, page*limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanChats(rows)
}

// ResolveSenderName mirrors whatsapp.py's get_sender_name lookup logic
// (exact JID match first, then a LIKE match on the phone-number part).
func (store *MessageStore) ResolveSenderName(senderJID string) (string, error) {
	var name sql.NullString
	err := store.db.QueryRow(`SELECT name FROM chats WHERE jid = ? LIMIT 1`, senderJID).Scan(&name)
	if err != nil && err != sql.ErrNoRows {
		return "", err
	}
	if err == nil && name.Valid && name.String != "" {
		return name.String, nil
	}

	phonePart := senderJID
	if idx := strings.Index(senderJID, "@"); idx >= 0 {
		phonePart = senderJID[:idx]
	}
	err = store.db.QueryRow(`SELECT name FROM chats WHERE jid LIKE ? LIMIT 1`, "%"+phonePart+"%").Scan(&name)
	if err != nil && err != sql.ErrNoRows {
		return "", err
	}
	if err == nil && name.Valid && name.String != "" {
		return name.String, nil
	}
	return senderJID, nil
}

func scanMessages(rows *sql.Rows) ([]MessageJSON, error) {
	var result []MessageJSON
	for rows.Next() {
		var timestamp time.Time
		var sender, content, chatJID, id string
		var chatName, mediaType sql.NullString
		var isFromMe bool
		if err := rows.Scan(&timestamp, &sender, &chatName, &content, &isFromMe, &chatJID, &id, &mediaType); err != nil {
			return nil, err
		}
		m := MessageJSON{
			Timestamp: timeStr(timestamp),
			Sender:    sender,
			Content:   content,
			IsFromMe:  isFromMe,
			ChatJID:   chatJID,
			ID:        id,
		}
		if chatName.Valid {
			n := chatName.String
			m.ChatName = &n
		}
		if mediaType.Valid {
			mt := mediaType.String
			m.MediaType = &mt
		}
		result = append(result, m)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

// ListMessagesParams mirrors the filters accepted by whatsapp.py's list_messages.
type ListMessagesParams struct {
	After             string
	Before            string
	SenderPhoneNumber string
	ChatJID           string
	Query             string
	Limit             int
	Page              int
}

// ListMessages mirrors whatsapp.py's list_messages base query exactly (no context expansion).
func (store *MessageStore) ListMessages(p ListMessagesParams) ([]MessageJSON, error) {
	sb := strings.Builder{}
	sb.WriteString(`SELECT messages.timestamp, messages.sender, chats.name, messages.content, messages.is_from_me, chats.jid, messages.id, messages.media_type FROM messages JOIN chats ON messages.chat_jid = chats.jid`)
	clauses := []string{hideTwinCopy}
	var params []interface{}
	if p.After != "" {
		clauses = append(clauses, "messages.timestamp > ?")
		params = append(params, p.After)
	}
	if p.Before != "" {
		clauses = append(clauses, "messages.timestamp < ?")
		params = append(params, p.Before)
	}
	if p.SenderPhoneNumber != "" {
		clauses = append(clauses, "messages.sender IN (?, ?)")
		user, twin := store.bothUsers(p.SenderPhoneNumber)
		params = append(params, user, twin)
	}
	if p.ChatJID != "" {
		clauses = append(clauses, "messages.chat_jid IN (?, ?)")
		id, twin := store.bothIDs(p.ChatJID)
		params = append(params, id, twin)
	}
	if p.Query != "" {
		clauses = append(clauses, "LOWER(messages.content) LIKE LOWER(?)")
		params = append(params, "%"+p.Query+"%")
	}
	sb.WriteString(" WHERE " + strings.Join(clauses, " AND "))
	sb.WriteString(" ORDER BY messages.timestamp DESC LIMIT ? OFFSET ?")
	offset := p.Page * p.Limit
	params = append(params, p.Limit, offset)

	rows, err := store.db.Query(sb.String(), params...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	msgs, err := scanMessages(rows)
	if err != nil {
		return nil, err
	}
	if err := store.attachReactions(msgs); err != nil {
		return nil, err
	}
	return msgs, nil
}

// GetMessageContext mirrors whatsapp.py's get_message_context exactly.
func (store *MessageStore) GetMessageContext(messageID string, before, after int) (*MessageContextJSON, error) {
	row := store.db.QueryRow(`
		SELECT messages.timestamp, messages.sender, chats.name, messages.content, messages.is_from_me, chats.jid, messages.id, messages.chat_jid, messages.media_type
		FROM messages JOIN chats ON messages.chat_jid = chats.jid
		WHERE messages.id = ?`, messageID)

	var timestamp time.Time
	var sender, content, chatJIDFromJoin, id, chatJID string
	var chatName, mediaType sql.NullString
	var isFromMe bool
	if err := row.Scan(&timestamp, &sender, &chatName, &content, &isFromMe, &chatJIDFromJoin, &id, &chatJID, &mediaType); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}

	target := MessageJSON{
		Timestamp: timeStr(timestamp),
		Sender:    sender,
		Content:   content,
		IsFromMe:  isFromMe,
		ChatJID:   chatJIDFromJoin,
		ID:        id,
	}
	if chatName.Valid {
		n := chatName.String
		target.ChatName = &n
	}
	if mediaType.Valid {
		mt := mediaType.String
		target.MediaType = &mt
	}

	chatID, twinID := store.bothIDs(chatJID)
	beforeRows, err := store.db.Query(`
		SELECT messages.timestamp, messages.sender, chats.name, messages.content, messages.is_from_me, chats.jid, messages.id, messages.media_type
		FROM messages JOIN chats ON messages.chat_jid = chats.jid
		WHERE messages.chat_jid IN (?, ?) AND messages.timestamp < ? AND `+hideTwinCopy+`
		ORDER BY messages.timestamp DESC LIMIT ?`, chatID, twinID, timestamp, before)
	if err != nil {
		return nil, err
	}
	beforeMsgs, err := scanMessages(beforeRows)
	beforeRows.Close()
	if err != nil {
		return nil, err
	}

	afterRows, err := store.db.Query(`
		SELECT messages.timestamp, messages.sender, chats.name, messages.content, messages.is_from_me, chats.jid, messages.id, messages.media_type
		FROM messages JOIN chats ON messages.chat_jid = chats.jid
		WHERE messages.chat_jid IN (?, ?) AND messages.timestamp > ? AND `+hideTwinCopy+`
		ORDER BY messages.timestamp ASC LIMIT ?`, chatID, twinID, timestamp, after)
	if err != nil {
		return nil, err
	}
	afterMsgs, err := scanMessages(afterRows)
	afterRows.Close()
	if err != nil {
		return nil, err
	}

	if beforeMsgs == nil {
		beforeMsgs = []MessageJSON{}
	}
	if afterMsgs == nil {
		afterMsgs = []MessageJSON{}
	}
	one := []MessageJSON{target}
	for _, group := range [][]MessageJSON{one, beforeMsgs, afterMsgs} {
		if err := store.attachReactions(group); err != nil {
			return nil, err
		}
	}
	target = one[0]
	return &MessageContextJSON{Message: target, Before: beforeMsgs, After: afterMsgs}, nil
}

// GetLastInteraction mirrors whatsapp.py's get_last_interaction query exactly.
func (store *MessageStore) GetLastInteraction(jid string) (*MessageJSON, error) {
	id, twin := store.bothIDs(jid)
	rows, err := store.db.Query(`
		SELECT m.timestamp, m.sender, c.name, m.content, m.is_from_me, c.jid, m.id, m.media_type
		FROM messages m JOIN chats c ON m.chat_jid = c.jid
		WHERE m.sender IN (?, ?) OR c.jid IN (?, ?)
		ORDER BY m.timestamp DESC LIMIT 1`, id, twin, id, twin)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	msgs, err := scanMessages(rows)
	if err != nil {
		return nil, err
	}
	if len(msgs) == 0 {
		return nil, nil
	}
	if err := store.attachReactions(msgs[:1]); err != nil {
		return nil, err
	}
	return &msgs[0], nil
}

// ListCallsFiltered mirrors whatsapp.py's list_calls query exactly.
func (store *MessageStore) ListCallsFiltered(chatJID, after, before string, limit int) ([]CallJSON, error) {
	var clauses []string
	var params []interface{}
	if chatJID != "" {
		clauses = append(clauses, "chat_jid IN (?, ?)")
		id, twin := store.bothIDs(chatJID)
		params = append(params, id, twin)
	}
	if after != "" {
		clauses = append(clauses, "start_time >= ?")
		params = append(params, after)
	}
	if before != "" {
		clauses = append(clauses, "start_time <= ?")
		params = append(params, before)
	}
	where := ""
	if len(clauses) > 0 {
		where = "WHERE " + strings.Join(clauses, " AND ")
	}
	params = append(params, limit)
	rows, err := store.db.Query(fmt.Sprintf(`SELECT id, chat_jid, caller, call_type, direction, status, start_time, end_time, duration_seconds FROM calls %s ORDER BY start_time DESC LIMIT ?`, where), params...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []CallJSON
	for rows.Next() {
		var id, chatJIDCol, caller, callType, direction, status string
		var startTime time.Time
		var endTime sql.NullTime
		var durationSeconds int
		if err := rows.Scan(&id, &chatJIDCol, &caller, &callType, &direction, &status, &startTime, &endTime, &durationSeconds); err != nil {
			return nil, err
		}
		c := CallJSON{
			ID: id, ChatJID: chatJIDCol, Caller: caller, CallType: callType,
			Direction: direction, Status: status, StartTime: timeStr(startTime),
			DurationSeconds: durationSeconds,
		}
		if endTime.Valid {
			e := timeStr(endTime.Time)
			c.EndTime = &e
		}
		result = append(result, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

// Extract text content from a message
func extractTextContent(msg *waProto.Message) string {
	if msg == nil {
		return ""
	}

	// Try to get text content
	if text := msg.GetConversation(); text != "" {
		return text
	} else if extendedText := msg.GetExtendedTextMessage(); extendedText != nil {
		return extendedText.GetText()
	}

	// The text under a picture, video or document.
	switch {
	case msg.GetImageMessage() != nil:
		return msg.GetImageMessage().GetCaption()
	case msg.GetVideoMessage() != nil:
		return msg.GetVideoMessage().GetCaption()
	case msg.GetDocumentMessage() != nil:
		return msg.GetDocumentMessage().GetCaption()
	case msg.GetDocumentWithCaptionMessage() != nil:
		return extractTextContent(msg.GetDocumentWithCaptionMessage().GetMessage())
	}
	return ""
}

// SendMessageResponse represents the response for the send message API
type SendMessageResponse struct {
	Success bool   `json:"success"`
	Message string `json:"message"`
}

// SendMessageRequest represents the request body for the send message API
type SendMessageRequest struct {
	Recipient string `json:"recipient"`
	Message   string `json:"message"`
	MediaPath string `json:"media_path,omitempty"`
	// Mentions are phone numbers or JIDs of people to really mention (notification + their name).
	// The message must contain "@<the same number>" where each person should appear. See mentions.go.
	Mentions []string `json:"mentions,omitempty"`
	// ReplyTo is the id of a message in the same chat to quote, so the new message is a real WhatsApp
	// reply linked to it. The message must be in the local message store. See reply.go.
	ReplyTo string `json:"reply_to,omitempty"`
}

// RevokeMessageRequest represents the request body for revoking (deleting) a message
type RevokeMessageRequest struct {
	MessageID string `json:"message_id"`
	ChatJID   string `json:"chat_jid"`
}

// Function to revoke ("delete for everyone") a message we previously sent.
//
// NOTE on the self-chat: your "Message yourself" chat exists under two address
// forms. Messages the bridge sends to your own number are stored under
// <number>@s.whatsapp.net, but the chat your phone displays is the @lid one.
// A revoke is only honored against the @lid JID — revoking against the
// @s.whatsapp.net form returns success but leaves the message on the phone.
func revokeWhatsAppMessage(client *whatsmeow.Client, chatJID string, messageID string) (bool, string) {
	if !client.IsConnected() {
		return false, "Not connected to WhatsApp"
	}

	jid, err := types.ParseJID(chatJID)
	if err != nil {
		return false, fmt.Sprintf("Error parsing chat JID: %v", err)
	}

	// Empty sender JID means we are revoking our own message.
	revoke := client.BuildRevoke(jid, types.EmptyJID, messageID)

	if _, err := client.SendMessage(context.Background(), jid, revoke); err != nil {
		return false, fmt.Sprintf("Error revoking message: %v", err)
	}

	return true, fmt.Sprintf("Message %s revoked in chat %s", messageID, chatJID)
}

// messageContext gives the text and the ContextInfo of a message that mentions people or answers a
// message. In a group the people are looked up first, because WhatsApp addresses them by LID there.
// Without mentions and reply the ContextInfo is nil and the text stays as it is.
func messageContext(client *whatsmeow.Client, store *MessageStore, recipient types.JID, message string, mentions []string, replyTo string) (string, *waProto.ContextInfo, error) {
	if len(mentions) == 0 && replyTo == "" {
		return message, nil, nil
	}
	var participants []types.GroupParticipant
	if recipient.Server == types.GroupServer {
		info, err := client.GetGroupInfo(context.Background(), recipient)
		if err != nil {
			return "", nil, fmt.Errorf("Error reading group members for the mention or reply: %v", err)
		}
		participants = info.Participants
	}
	text := message
	ctxInfo := &waProto.ContextInfo{}
	if len(mentions) > 0 {
		var jids []string
		var err error
		text, jids, err = applyMentions(message, mentions, participants)
		if err != nil {
			return "", nil, fmt.Errorf("Mention error: %v", err)
		}
		ctxInfo.MentionedJID = jids
	}
	if replyTo != "" {
		var own types.JID
		if client.Store.ID != nil {
			own = client.Store.ID.ToNonAD()
		}
		if err := applyReply(ctxInfo, store, replyTo, recipient, own, participants); err != nil {
			return "", nil, fmt.Errorf("Reply error: %v", err)
		}
	}
	return text, ctxInfo, nil
}

// Function to send a WhatsApp message
func sendWhatsAppMessage(client *whatsmeow.Client, store *MessageStore, recipient string, message string, mediaPath string, mentions []string, replyTo string) (bool, string) {
	if !client.IsConnected() {
		return false, "Not connected to WhatsApp"
	}

	// Create JID for recipient
	var recipientJID types.JID
	var err error

	// Check if recipient is a JID
	isJID := strings.Contains(recipient, "@")

	if isJID {
		// Parse the JID string
		recipientJID, err = types.ParseJID(recipient)
		if err != nil {
			return false, fmt.Sprintf("Error parsing JID: %v", err)
		}
	} else {
		// Create JID from phone number
		recipientJID = types.JID{
			User:   recipient,
			Server: "s.whatsapp.net", // For personal chats
		}
	}

	msg := &waProto.Message{}

	// Check if we have media to send
	if mediaPath != "" {
		// Read media file
		mediaData, err := os.ReadFile(mediaPath)
		if err != nil {
			return false, fmt.Sprintf("Error reading media file: %v", err)
		}

		// Determine media type and mime type based on file extension
		fileExt := strings.ToLower(mediaPath[strings.LastIndex(mediaPath, ".")+1:])
		var mediaType whatsmeow.MediaType
		var mimeType string

		// Handle different media types
		switch fileExt {
		// Image types
		case "jpg", "jpeg":
			mediaType = whatsmeow.MediaImage
			mimeType = "image/jpeg"
		case "png":
			mediaType = whatsmeow.MediaImage
			mimeType = "image/png"
		case "gif":
			mediaType = whatsmeow.MediaImage
			mimeType = "image/gif"
		case "webp":
			mediaType = whatsmeow.MediaImage
			mimeType = "image/webp"

		// Audio types
		case "ogg":
			mediaType = whatsmeow.MediaAudio
			mimeType = "audio/ogg; codecs=opus"

		// Video types
		case "mp4":
			mediaType = whatsmeow.MediaVideo
			mimeType = "video/mp4"
		case "avi":
			mediaType = whatsmeow.MediaVideo
			mimeType = "video/avi"
		case "mov":
			mediaType = whatsmeow.MediaVideo
			mimeType = "video/quicktime"

		// Document types (for any other file type)
		default:
			mediaType = whatsmeow.MediaDocument
			mimeType = documentMimeType(mediaPath)
		}

		// Upload media to WhatsApp servers
		resp, err := client.Upload(context.Background(), mediaData, mediaType)
		if err != nil {
			return false, fmt.Sprintf("Error uploading media: %v", err)
		}

		fmt.Println("Media uploaded", resp)

		// Create the appropriate message type based on media type
		switch mediaType {
		case whatsmeow.MediaImage:
			msg.ImageMessage = &waProto.ImageMessage{
				Caption:       proto.String(message),
				Mimetype:      proto.String(mimeType),
				URL:           &resp.URL,
				DirectPath:    &resp.DirectPath,
				MediaKey:      resp.MediaKey,
				FileEncSHA256: resp.FileEncSHA256,
				FileSHA256:    resp.FileSHA256,
				FileLength:    &resp.FileLength,
			}
		case whatsmeow.MediaAudio:
			// Handle ogg audio files
			var seconds uint32 = 30 // Default fallback
			var waveform []byte = nil

			// Try to analyze the ogg file
			if strings.Contains(mimeType, "ogg") {
				analyzedSeconds, analyzedWaveform, err := analyzeOggOpus(mediaData)
				if err == nil {
					seconds = analyzedSeconds
					waveform = analyzedWaveform
				} else {
					return false, fmt.Sprintf("Failed to analyze Ogg Opus file: %v", err)
				}
			} else {
				fmt.Printf("Not an Ogg Opus file: %s\n", mimeType)
			}

			msg.AudioMessage = &waProto.AudioMessage{
				Mimetype:      proto.String(mimeType),
				URL:           &resp.URL,
				DirectPath:    &resp.DirectPath,
				MediaKey:      resp.MediaKey,
				FileEncSHA256: resp.FileEncSHA256,
				FileSHA256:    resp.FileSHA256,
				FileLength:    &resp.FileLength,
				Seconds:       proto.Uint32(seconds),
				PTT:           proto.Bool(true),
				Waveform:      waveform,
			}
		case whatsmeow.MediaVideo:
			msg.VideoMessage = &waProto.VideoMessage{
				Caption:       proto.String(message),
				Mimetype:      proto.String(mimeType),
				URL:           &resp.URL,
				DirectPath:    &resp.DirectPath,
				MediaKey:      resp.MediaKey,
				FileEncSHA256: resp.FileEncSHA256,
				FileSHA256:    resp.FileSHA256,
				FileLength:    &resp.FileLength,
			}
		case whatsmeow.MediaDocument:
			msg.DocumentMessage = &waProto.DocumentMessage{
				Title:         proto.String(mediaPath[strings.LastIndex(mediaPath, "/")+1:]),
				FileName:      proto.String(mediaPath[strings.LastIndex(mediaPath, "/")+1:]),
				Caption:       proto.String(message),
				Mimetype:      proto.String(mimeType),
				URL:           &resp.URL,
				DirectPath:    &resp.DirectPath,
				MediaKey:      resp.MediaKey,
				FileEncSHA256: resp.FileEncSHA256,
				FileSHA256:    resp.FileSHA256,
				FileLength:    &resp.FileLength,
			}
		}
	} else if len(mentions) > 0 || replyTo != "" {
		// A real mention or a reply needs an ExtendedTextMessage with a ContextInfo (see mentions.go and reply.go).
		text, ctxInfo, err := messageContext(client, store, recipientJID, message, mentions, replyTo)
		if err != nil {
			return false, err.Error()
		}
		msg.ExtendedTextMessage = &waProto.ExtendedTextMessage{
			Text:        proto.String(text),
			ContextInfo: ctxInfo,
		}
	} else {
		msg.Conversation = proto.String(message)
	}

	// Send message
	resp, err := client.SendMessage(context.Background(), recipientJID, msg)

	if err != nil {
		return false, fmt.Sprintf("Error sending message: %v", err)
	}

	// WhatsApp does not echo our own sends back, so save the message here. A failure to save
	// must not turn a delivered message into an error for the caller.
	var ownUser string
	if client.Store.ID != nil {
		ownUser = client.Store.ID.User
	}
	if err := recordSentMessage(store, ownUser, recipientJID, msg, resp.ID, resp.Timestamp); err != nil {
		fmt.Printf("Could not save the sent message %s: %v\n", resp.ID, err)
	}

	// Include the message ID so callers can later revoke/delete it.
	return true, fmt.Sprintf("Message sent to %s (ID: %s)", recipient, resp.ID)
}

var unsafeFilenameChars = regexp.MustCompile(`[^A-Za-z0-9_-]`)

// sanitizeMessageIDForFilename strips everything except alphanumerics/underscore/hyphen
// so a messageID can never inject path separators (e.g. "../") or other unsafe
// characters into a filename built from it. WhatsApp message IDs are normally
// alphanumeric, but the ID travels in from message metadata rather than input we
// generate ourselves, so it must not be trusted verbatim in a filesystem path.
func sanitizeMessageIDForFilename(messageID string) string {
	return unsafeFilenameChars.ReplaceAllString(messageID, "")
}

// Extract media info from a message
//
// filename is keyed on messageID (not just a second-granularity timestamp) because
// multiple media messages arriving within the same second previously collided on an
// identical "image_20260702_150405.jpg"-style filename, silently overwriting each
// other on disk before download_media could retrieve the distinct original bytes.
func extractMediaInfo(msg *waProto.Message, messageID string) (mediaType string, filename string, url string, mediaKey []byte, fileSHA256 []byte, fileEncSHA256 []byte, fileLength uint64) {
	if msg == nil {
		return "", "", "", nil, nil, nil, 0
	}
	msg = unwrapMessage(msg) // disappearing, view once, document with caption
	safeID := sanitizeMessageIDForFilename(messageID)

	// Round video notes are videos; stickers are kept too.
	if ptv := msg.GetPtvMessage(); ptv != nil {
		return "video", "video_" + safeID + ".mp4",
			ptv.GetURL(), ptv.GetMediaKey(), ptv.GetFileSHA256(), ptv.GetFileEncSHA256(), ptv.GetFileLength()
	}
	if st := msg.GetStickerMessage(); st != nil {
		return "sticker", "sticker_" + safeID + ".webp",
			st.GetURL(), st.GetMediaKey(), st.GetFileSHA256(), st.GetFileEncSHA256(), st.GetFileLength()
	}

	// Check for image message
	if img := msg.GetImageMessage(); img != nil {
		return "image", "image_" + safeID + ".jpg",
			img.GetURL(), img.GetMediaKey(), img.GetFileSHA256(), img.GetFileEncSHA256(), img.GetFileLength()
	}

	// Check for video message
	if vid := msg.GetVideoMessage(); vid != nil {
		return "video", "video_" + safeID + ".mp4",
			vid.GetURL(), vid.GetMediaKey(), vid.GetFileSHA256(), vid.GetFileEncSHA256(), vid.GetFileLength()
	}

	// Check for audio message
	if aud := msg.GetAudioMessage(); aud != nil {
		return "audio", "audio_" + safeID + ".ogg",
			aud.GetURL(), aud.GetMediaKey(), aud.GetFileSHA256(), aud.GetFileEncSHA256(), aud.GetFileLength()
	}

	// Check for document message
	if doc := msg.GetDocumentMessage(); doc != nil {
		filename := doc.GetFileName()
		if filename == "" {
			filename = "document_" + safeID
		}
		return "document", filename,
			doc.GetURL(), doc.GetMediaKey(), doc.GetFileSHA256(), doc.GetFileEncSHA256(), doc.GetFileLength()
	}

	return "", "", "", nil, nil, nil, 0
}

// Handle regular incoming messages with media support
func handleMessage(client *whatsmeow.Client, messageStore *MessageStore, msg *events.Message, logger waLog.Logger) {
	// Save message to database
	chatJID := msg.Info.Chat.String()
	sender := msg.Info.Sender.User

	// Protocol messages (edits, deletions, messages between the user's own devices) carry
	// no chat text; their kind and the id of the message they are about are logged, so it
	// can be seen what the phone sends after it uploads an old file again.
	if pm := msg.Message.GetProtocolMessage(); pm != nil {
		fmt.Printf("[%s] protocol message %s about %s (from me: %v)\n", msg.Info.Timestamp.Format("2006-01-02 15:04:05"),
			pm.GetType(), pm.GetKey().GetID(), msg.Info.IsFromMe)
	}

	// A reaction is kept with the message it reacts to, not as a message of its own.
	if isReaction, err := recordReaction(messageStore, msg.Info.Chat, sender, msg.Info.IsFromMe, msg.Info.Timestamp, msg.Message); isReaction {
		if err != nil {
			logger.Warnf("Failed to store reaction: %v", err)
		} else {
			fmt.Printf("[%s] reaction by %s in %s\n", msg.Info.Timestamp.Format("2006-01-02 15:04:05"), sender, chatJID)
		}
		return
	}

	// Get appropriate chat name (pass nil for conversation since we don't have one for regular messages)
	name := GetChatName(client, messageStore, msg.Info.Chat, chatJID, nil, sender, logger)

	// Update chat in database with the message timestamp (keeps last message time updated)
	err := messageStore.StoreChat(chatJID, name, msg.Info.Timestamp)
	if err != nil {
		logger.Warnf("Failed to store chat: %v", err)
	}

	if err := linkChat(context.Background(), client, messageStore, msg.Info.Chat); err != nil {
		logger.Warnf("Failed to pair the two ids of %s: %v", chatJID, err)
	}

	// Extract text content
	content := messageText(msg.Message)

	// Extract media info
	mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength := extractMediaInfo(msg.Message, msg.Info.ID)

	// Skip if there's no content and no media
	if content == "" && mediaType == "" {
		// Named in the log, so a kind of message that gets lost can be seen.
		if msg.Message.GetProtocolMessage() == nil {
			fmt.Printf("[%s] not stored: %s (id %s, from me: %v)\n", msg.Info.Timestamp.Format("2006-01-02 15:04:05"),
				messageKinds(msg.Message), msg.Info.ID, msg.Info.IsFromMe)
		}
		return
	}

	// Store message in database
	err = messageStore.StoreMessage(
		msg.Info.ID,
		chatJID,
		sender,
		content,
		msg.Info.Timestamp,
		msg.Info.IsFromMe,
		mediaType,
		filename,
		url,
		mediaKey,
		fileSHA256,
		fileEncSHA256,
		fileLength,
	)

	if err == nil && mediaType != "" {
		// Store the file itself now, while WhatsApp's servers still have it.
		directPath, mimeType := extractMediaExtras(msg.Message)
		if err := messageStore.SetMediaExtras(msg.Info.ID, chatJID, msg.Info.Sender.ToNonAD().String(), directPath, mimeType); err != nil {
			logger.Warnf("Failed to store media details: %v", err)
		}
		archiver.enqueue(msg.Info.ID, chatJID)
	}

	if err != nil {
		logger.Warnf("Failed to store message: %v", err)
	} else {
		// Log message reception
		timestamp := msg.Info.Timestamp.Format("2006-01-02 15:04:05")
		direction := "←"
		if msg.Info.IsFromMe {
			direction = "→"
		}

		// Log based on message type
		if mediaType != "" {
			fmt.Printf("[%s] %s %s: [%s: %s] %s\n", timestamp, direction, sender, mediaType, filename, content)
		} else if content != "" {
			fmt.Printf("[%s] %s %s: %s\n", timestamp, direction, sender, content)
		}
	}

	// Auto-responder hook (event-driven, allowlisted, dry-run-safe; see responder.go).
	// It answers plain text only, never the text under a picture or file.
	if mediaType == "" {
		maybeAutoRespond(client, msg, extractTextContent(msg.Message))
	}
}

// handleCallOffer records an incoming/outgoing call offer.
//
// NOTE: Capture is effectively incoming/connected-only. whatsmeow emits
// CallOffer only when the local device RECEIVES a ringing event from WhatsApp
// servers — there is no equivalent server-push for calls initiated by this
// device, so direction="outgoing" rarely fires in practice and there is no
// retroactive call history available via this event path.
func handleCallOffer(client *whatsmeow.Client, store *MessageStore, meta types.BasicCallMeta, callType string, logger waLog.Logger) {
	chatJID := meta.From.String()
	direction := "incoming"
	if client.Store.ID != nil && meta.CallCreator.User == client.Store.ID.User {
		direction = "outgoing"
	}
	if err := store.RecordCallOffer(meta.CallID, chatJID, meta.From.User, callType, direction, meta.Timestamp); err != nil {
		logger.Warnf("Failed to store call offer %s: %v", meta.CallID, err)
	} else {
		logger.Infof("Call offer %s from %s (%s, %s)", meta.CallID, meta.From.User, callType, direction)
	}
}

// DownloadMediaRequest represents the request body for the download media API
type DownloadMediaRequest struct {
	MessageID string `json:"message_id"`
	ChatJID   string `json:"chat_jid"`
}

// DownloadMediaResponse represents the response for the download media API
type DownloadMediaResponse struct {
	Success  bool   `json:"success"`
	Message  string `json:"message"`
	Filename string `json:"filename,omitempty"`
	Path     string `json:"path,omitempty"`
}

// Store additional media info in the database
func (store *MessageStore) StoreMediaInfo(id, chatJID, url string, mediaKey, fileSHA256, fileEncSHA256 []byte, fileLength uint64) error {
	_, err := store.db.Exec(
		"UPDATE messages SET url = ?, media_key = ?, file_sha256 = ?, file_enc_sha256 = ?, file_length = ? WHERE id = ? AND chat_jid = ?",
		url, mediaKey, fileSHA256, fileEncSHA256, fileLength, id, chatJID,
	)
	return err
}

// Get media info from the database
func (store *MessageStore) GetMediaInfo(id, chatJID string) (string, string, string, []byte, []byte, []byte, uint64, error) {
	var mediaType, filename, url string
	var mediaKey, fileSHA256, fileEncSHA256 []byte
	var fileLength uint64

	err := store.db.QueryRow(
		"SELECT media_type, filename, url, media_key, file_sha256, file_enc_sha256, file_length FROM messages WHERE id = ? AND chat_jid = ?",
		id, chatJID,
	).Scan(&mediaType, &filename, &url, &mediaKey, &fileSHA256, &fileEncSHA256, &fileLength)

	return mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength, err
}

// MediaDownloader implements the whatsmeow.DownloadableMessage interface
type MediaDownloader struct {
	URL           string
	DirectPath    string
	MediaKey      []byte
	FileLength    uint64
	FileSHA256    []byte
	FileEncSHA256 []byte
	MediaType     whatsmeow.MediaType
}

// GetDirectPath implements the DownloadableMessage interface
func (d *MediaDownloader) GetDirectPath() string {
	return d.DirectPath
}

// GetURL implements the DownloadableMessage interface
func (d *MediaDownloader) GetURL() string {
	return d.URL
}

// GetMediaKey implements the DownloadableMessage interface
func (d *MediaDownloader) GetMediaKey() []byte {
	return d.MediaKey
}

// GetFileLength implements the DownloadableMessage interface
func (d *MediaDownloader) GetFileLength() uint64 {
	return d.FileLength
}

// GetFileSHA256 implements the DownloadableMessage interface
func (d *MediaDownloader) GetFileSHA256() []byte {
	return d.FileSHA256
}

// GetFileEncSHA256 implements the DownloadableMessage interface
func (d *MediaDownloader) GetFileEncSHA256() []byte {
	return d.FileEncSHA256
}

// GetMediaType implements the DownloadableMessage interface
func (d *MediaDownloader) GetMediaType() whatsmeow.MediaType {
	return d.MediaType
}

// downloadMedia returns the stored file of a message, fetching it first when it is not
// stored yet (see media_archive.go).
func downloadMedia(client *whatsmeow.Client, messageStore *MessageStore, messageID, chatJID string) (bool, string, string, string, error) {
	if archiver == nil {
		return false, "", "", "", fmt.Errorf("the media archive is not running")
	}
	path, err := archiver.fetch(context.Background(), messageID, chatJID, true)
	if err != nil {
		return false, "", "", "", err
	}
	row, err := messageStore.loadMediaRow(messageID, chatJID)
	if err != nil {
		return false, "", "", "", err
	}
	return true, row.MediaType, filepath.Base(path), path, nil
}

// Extract direct path from a WhatsApp media URL
func extractDirectPathFromURL(url string) string {
	// The direct path is typically in the URL, we need to extract it
	// Example URL: https://mmg.whatsapp.net/v/t62.7118-24/13812002_698058036224062_3424455886509161511_n.enc?ccb=11-4&oh=...

	// Find the path part after the domain
	parts := strings.SplitN(url, ".net/", 2)
	if len(parts) < 2 {
		return url // Return original URL if parsing fails
	}

	// Keep the FULL path including the query string. whatsmeow's
	// DownloadMediaWithPath builds "https://<host><directPath>&hash=...", so the
	// directPath must already contain the "?ccb=...&oh=...&oe=..." query from the
	// original URL — stripping it produces a malformed URL and a 403 from the CDN.
	return "/" + parts[1]
}

// Start a REST API server to expose the WhatsApp client functionality
func startRESTServer(client *whatsmeow.Client, messageStore *MessageStore, port int, handler http.Handler) {
	// Handler for sending messages
	http.HandleFunc("/api/send", func(w http.ResponseWriter, r *http.Request) {
		// Only allow POST requests
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		// Parse the request body
		var req SendMessageRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}

		// Validate request
		if req.Recipient == "" {
			http.Error(w, "Recipient is required", http.StatusBadRequest)
			return
		}

		if req.Message == "" && req.MediaPath == "" {
			http.Error(w, "Message or media path is required", http.StatusBadRequest)
			return
		}

		fmt.Println("Received request to send message", req.Message, req.MediaPath)

		// Send the message
		success, message := sendWhatsAppMessage(client, messageStore, req.Recipient, req.Message, req.MediaPath, req.Mentions, req.ReplyTo)
		fmt.Println("Message sent", success, message)
		// Set response headers
		w.Header().Set("Content-Type", "application/json")

		// Set appropriate status code
		if !success {
			w.WriteHeader(http.StatusInternalServerError)
		}

		// Send response
		json.NewEncoder(w).Encode(SendMessageResponse{
			Success: success,
			Message: message,
		})
	})

	registerPictureRoutes(http.DefaultServeMux, client, messageStore)

	// Handler for downloading media
	http.HandleFunc("/api/download", func(w http.ResponseWriter, r *http.Request) {
		// Only allow POST requests
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		// Parse the request body
		var req DownloadMediaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}

		// Validate request
		if req.MessageID == "" || req.ChatJID == "" {
			http.Error(w, "Message ID and Chat JID are required", http.StatusBadRequest)
			return
		}

		// Download the media
		success, mediaType, filename, path, err := downloadMedia(client, messageStore, req.MessageID, req.ChatJID)

		// Set response headers
		w.Header().Set("Content-Type", "application/json")

		// Handle download result
		if !success || err != nil {
			errMsg := "Unknown error"
			if err != nil {
				errMsg = err.Error()
			}

			w.WriteHeader(http.StatusInternalServerError)
			json.NewEncoder(w).Encode(DownloadMediaResponse{
				Success: false,
				Message: fmt.Sprintf("Failed to download media: %s", errMsg),
			})
			return
		}

		// Send successful response
		json.NewEncoder(w).Encode(DownloadMediaResponse{
			Success:  true,
			Message:  fmt.Sprintf("Successfully downloaded %s media", mediaType),
			Filename: filename,
			Path:     path,
		})
	})

	// Handler for revoking (deleting) messages
	http.HandleFunc("/api/revoke", func(w http.ResponseWriter, r *http.Request) {
		// Only allow POST requests
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		// Parse the request body
		var req RevokeMessageRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}

		// Validate request
		if req.MessageID == "" || req.ChatJID == "" {
			http.Error(w, "Message ID and Chat JID are required", http.StatusBadRequest)
			return
		}

		// Revoke the message
		success, message := revokeWhatsAppMessage(client, req.ChatJID, req.MessageID)

		// Set response headers
		w.Header().Set("Content-Type", "application/json")

		// Set appropriate status code
		if !success {
			w.WriteHeader(http.StatusInternalServerError)
		}

		// Send response
		json.NewEncoder(w).Encode(SendMessageResponse{
			Success: success,
			Message: message,
		})
	})

	// ---- Read endpoints (GET) ----

	writeJSON := func(w http.ResponseWriter, status int, v interface{}) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		json.NewEncoder(w).Encode(v)
	}

	queryIntDefault := func(r *http.Request, key string, def int) int {
		v := r.URL.Query().Get(key)
		if v == "" {
			return def
		}
		n, err := strconv.Atoi(v)
		if err != nil {
			return def
		}
		return n
	}

	queryBoolDefault := func(r *http.Request, key string, def bool) bool {
		v := r.URL.Query().Get(key)
		if v == "" {
			return def
		}
		b, err := strconv.ParseBool(v)
		if err != nil {
			return def
		}
		return b
	}

	// GET /api/chats?query=&limit=&page=&include_last_message=&sort_by=
	http.HandleFunc("/api/chats", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		q := r.URL.Query()
		chats, err := messageStore.ListChats(
			q.Get("query"),
			queryIntDefault(r, "limit", 20),
			queryIntDefault(r, "page", 0),
			queryBoolDefault(r, "include_last_message", true),
			q.Get("sort_by"),
		)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if chats == nil {
			chats = []ChatJSON{}
		}
		writeJSON(w, http.StatusOK, chats)
	})

	// GET /api/chat?jid=&include_last_message=
	http.HandleFunc("/api/chat", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		jid := r.URL.Query().Get("jid")
		if jid == "" {
			http.Error(w, "jid is required", http.StatusBadRequest)
			return
		}
		chat, err := messageStore.GetChat(jid, queryBoolDefault(r, "include_last_message", true))
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if chat == nil {
			writeJSON(w, http.StatusNotFound, nil)
			return
		}
		writeJSON(w, http.StatusOK, chat)
	})

	// GET /api/chat/direct?phone=
	http.HandleFunc("/api/chat/direct", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		phone := r.URL.Query().Get("phone")
		if phone == "" {
			http.Error(w, "phone is required", http.StatusBadRequest)
			return
		}
		chat, err := messageStore.GetDirectChatByContact(phone)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if chat == nil {
			writeJSON(w, http.StatusNotFound, nil)
			return
		}
		writeJSON(w, http.StatusOK, chat)
	})

	// GET /api/contacts/search?query=
	http.HandleFunc("/api/contacts/search", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		contacts, err := messageStore.SearchContacts(r.URL.Query().Get("query"))
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if contacts == nil {
			contacts = []ContactJSON{}
		}
		writeJSON(w, http.StatusOK, contacts)
	})

	// GET /api/contacts/chats?jid=&limit=&page=
	http.HandleFunc("/api/contacts/chats", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		jid := r.URL.Query().Get("jid")
		if jid == "" {
			http.Error(w, "jid is required", http.StatusBadRequest)
			return
		}
		chats, err := messageStore.GetContactChats(jid, queryIntDefault(r, "limit", 20), queryIntDefault(r, "page", 0))
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if chats == nil {
			chats = []ChatJSON{}
		}
		writeJSON(w, http.StatusOK, chats)
	})

	// GET /api/contacts/resolve?jid=
	http.HandleFunc("/api/contacts/resolve", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		jid := r.URL.Query().Get("jid")
		if jid == "" {
			http.Error(w, "jid is required", http.StatusBadRequest)
			return
		}
		name, err := messageStore.ResolveSenderName(jid)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"name": name})
	})

	// GET /api/messages?after=&before=&sender=&chat_jid=&query=&limit=&page=
	http.HandleFunc("/api/messages", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		q := r.URL.Query()
		msgs, err := messageStore.ListMessages(ListMessagesParams{
			After:             q.Get("after"),
			Before:            q.Get("before"),
			SenderPhoneNumber: q.Get("sender"),
			ChatJID:           q.Get("chat_jid"),
			Query:             q.Get("query"),
			Limit:             queryIntDefault(r, "limit", 20),
			Page:              queryIntDefault(r, "page", 0),
		})
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if msgs == nil {
			msgs = []MessageJSON{}
		}
		writeJSON(w, http.StatusOK, msgs)
	})

	// GET /api/messages/context?message_id=&before=&after=
	http.HandleFunc("/api/messages/context", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		messageID := r.URL.Query().Get("message_id")
		if messageID == "" {
			http.Error(w, "message_id is required", http.StatusBadRequest)
			return
		}
		ctx, err := messageStore.GetMessageContext(messageID, queryIntDefault(r, "before", 5), queryIntDefault(r, "after", 5))
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if ctx == nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": fmt.Sprintf("Message with ID %s not found", messageID)})
			return
		}
		writeJSON(w, http.StatusOK, ctx)
	})

	// GET /api/last-interaction?jid=
	http.HandleFunc("/api/last-interaction", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		jid := r.URL.Query().Get("jid")
		if jid == "" {
			http.Error(w, "jid is required", http.StatusBadRequest)
			return
		}
		msg, err := messageStore.GetLastInteraction(jid)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if msg == nil {
			writeJSON(w, http.StatusNotFound, nil)
			return
		}
		writeJSON(w, http.StatusOK, msg)
	})

	// GET /api/calls?chat_jid=&after=&before=&limit=
	http.HandleFunc("/api/calls", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		q := r.URL.Query()
		calls, err := messageStore.ListCallsFiltered(q.Get("chat_jid"), q.Get("after"), q.Get("before"), queryIntDefault(r, "limit", 20))
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if calls == nil {
			calls = []CallJSON{}
		}
		writeJSON(w, http.StatusOK, calls)
	})

	// Start the server. Host/port are overridable via env vars so the bridge
	// can be bound to loopback-only when it sits behind a reverse proxy
	// (e.g. Caddy on a shared host where 8080 is already taken).
	host := os.Getenv("WHATSAPP_BRIDGE_HOST")
	if envPort := os.Getenv("WHATSAPP_BRIDGE_PORT"); envPort != "" {
		if p, err := strconv.Atoi(envPort); err == nil {
			port = p
		}
	}
	serverAddr := fmt.Sprintf("%s:%d", host, port)
	fmt.Printf("Starting REST API server on %s...\n", serverAddr)

	// Run server in a goroutine so it doesn't block
	go func() {
		if err := http.ListenAndServe(serverAddr, handler); err != nil {
			fmt.Printf("REST API server error: %v\n", err)
		}
	}()
}

func main() {
	// Set up logger
	logLevel := os.Getenv("WA_LOG_LEVEL") // DEBUG shows every stanza WhatsApp sends, for diagnosis only
	if logLevel == "" {
		logLevel = "INFO"
	}
	logger := waLog.Stdout("Client", logLevel, true)
	logger.Infof("Starting WhatsApp client...")

	// Create database connection for storing session data
	dbLog := waLog.Stdout("Database", "INFO", true)

	// Create directory for database if it doesn't exist
	if err := os.MkdirAll("store", 0755); err != nil {
		logger.Errorf("Failed to create store directory: %v", err)
		return
	}

	accountCfg, err := accountConfigFromEnv()
	if err != nil {
		logger.Errorf("Bad account settings: %v", err)
		os.Exit(1)
	}
	if accountCfg != nil {
		accountCfg.useDeviceName()
	}

	container, err := sqlstore.New(context.Background(), "sqlite3", "file:store/whatsapp.db?_foreign_keys=on", dbLog)
	if err != nil {
		logger.Errorf("Failed to connect to database: %v", err)
		return
	}

	// Get device store - This contains session information
	deviceStore, err := container.GetFirstDevice(context.Background())
	if err != nil {
		if err == sql.ErrNoRows {
			// No device exists, create one
			deviceStore = container.NewDevice()
			logger.Infof("Created new device")
		} else {
			logger.Errorf("Failed to get device: %v", err)
			return
		}
	}

	// Create client instance
	client := whatsmeow.NewClient(deviceStore, logger)
	if client == nil {
		logger.Errorf("Failed to create WhatsApp client")
		return
	}

	// Initialize message store
	messageStore, err := NewMessageStore()
	if err != nil {
		logger.Errorf("Failed to initialize message store: %v", err)
		return
	}
	defer messageStore.Close()

	// Setup event handling for messages and history sync
	client.AddEventHandler(func(evt interface{}) {
		switch v := evt.(type) {
		case *events.Message:
			// The phone's own copy of an old message, asked for by the media archive:
			// handed to the waiting fetch, never stored as a new message.
			if routeResentCopy(v) {
				break
			}
			// Process regular messages
			handleMessage(client, messageStore, v, logger)

		case *events.HistorySync:
			// Process history sync events
			handleHistorySync(client, messageStore, v, logger)

		case *events.CallOffer:
			handleCallOffer(client, messageStore, v.BasicCallMeta, callOfferType(v.Data), logger)

		case *events.CallOfferNotice:
			callType := "voice"
			if strings.EqualFold(v.Media, "video") {
				callType = "video"
			}
			handleCallOffer(client, messageStore, v.BasicCallMeta, callType, logger)

		case *events.CallReject:
			if err := messageStore.RecordCallTerminate(v.CallID, v.Timestamp, "rejected"); err != nil {
				logger.Warnf("Failed to record call reject %s: %v", v.CallID, err)
			}

		case *events.CallAccept:
			if err := messageStore.RecordCallAccept(v.CallID, v.Timestamp); err != nil {
				logger.Warnf("Failed to record call accept %s: %v", v.CallID, err)
			}

		case *events.CallTerminate:
			if err := messageStore.RecordCallTerminate(v.CallID, v.Timestamp, v.Reason); err != nil {
				logger.Warnf("Failed to record call terminate %s: %v", v.CallID, err)
			}

		case *events.MediaRetry:
			if ch, ok := mediaRetryChans.Load(v.MessageID); ok {
				select {
				case ch.(chan *events.MediaRetry) <- v:
				default: // a second answer for the same message; never block the event loop
				}
			}

		case *events.Connected:
			logger.Infof("Connected to WhatsApp")

		case *events.LoggedOut:
			logger.Warnf("Device logged out, please scan QR code to log in again")
		}
	})

	if accountCfg != nil {
		runNamedAccount(*accountCfg, client, messageStore, logger)
		return
	}

	// Create channel to track connection success
	connected := make(chan bool, 1)

	// Connect to WhatsApp
	if client.Store.ID == nil {
		// No ID stored, this is a new client, need to pair with phone
		qrChan, _ := client.GetQRChannel(context.Background())
		err = client.Connect()
		if err != nil {
			logger.Errorf("Failed to connect: %v", err)
			return
		}

		// Print QR code for pairing with phone
		for evt := range qrChan {
			if evt.Event == "code" {
				fmt.Println("\nScan this QR code with your WhatsApp app:")
				qrterminal.GenerateHalfBlock(evt.Code, qrterminal.L, os.Stdout)
				// Half-block QR rendering depends on the terminal/font
				// supporting Unicode block glyphs cleanly over SSH. Also
				// print the raw pairing string so it can be turned into a
				// proper QR image (e.g. `qrencode`) if the terminal art
				// looks broken/unscannable.
				fmt.Printf("\nRaw pairing code (for qrencode etc. if the QR above doesn't scan):\n%s\n", evt.Code)
			} else if evt.Event == "success" {
				connected <- true
				break
			}
		}

		// Wait for connection
		select {
		case <-connected:
			fmt.Println("\nSuccessfully connected and authenticated!")
		case <-time.After(3 * time.Minute):
			logger.Errorf("Timeout waiting for QR code scan")
			return
		}
	} else {
		// Already logged in, just connect
		err = client.Connect()
		if err != nil {
			logger.Errorf("Failed to connect: %v", err)
			return
		}
		connected <- true
	}

	// Wait a moment for connection to stabilize
	time.Sleep(2 * time.Second)

	if !client.IsConnected() {
		logger.Errorf("Failed to establish stable connection")
		return
	}

	fmt.Println("\n✓ Connected to WhatsApp! Type 'help' for commands.")

	// Start REST API server
	// The media archive: store every file on this server (media_archive.go).
	archiver = newMediaArchiver(client, messageStore, "store")
	pictureTmp = "store" // the service may not write anywhere else
	registerMediaRoutes(archiver)
	go archiver.run(context.Background())
	go keepChatsLinked(context.Background(), client, messageStore, 5*time.Minute, logger)
	go archiver.runSweeps(context.Background(), 45*time.Second, 30*time.Minute)

	startRESTServer(client, messageStore, 8080, nil)

	// Create a channel to keep the main goroutine alive
	exitChan := make(chan os.Signal, 1)
	signal.Notify(exitChan, syscall.SIGINT, syscall.SIGTERM)

	fmt.Println("REST server is running. Press Ctrl+C to disconnect and exit.")

	// Wait for termination signal
	<-exitChan

	fmt.Println("Disconnecting...")
	// Disconnect client
	client.Disconnect()
}

// runNamedAccount serves the API first and links on request (account.go).
func runNamedAccount(cfg accountConfig, client *whatsmeow.Client, messageStore *MessageStore, logger waLog.Logger) {
	acc := newAccount(cfg, client, "store", logger)
	client.PrePairCallback = acc.allowPairing
	client.AddEventHandler(acc.handleEvent)

	archiver = newMediaArchiver(client, messageStore, "store")
	registerMediaRoutes(archiver)
	go archiver.run(context.Background())
	go keepChatsLinked(context.Background(), client, messageStore, 5*time.Minute, logger)
	go archiver.runSweeps(context.Background(), 45*time.Second, 30*time.Minute)

	startRESTServer(client, messageStore, 8080, acc.handler(http.DefaultServeMux))
	if err := acc.start(); err != nil {
		logger.Errorf("Failed to connect: %v", err)
		os.Exit(1)
	}

	exitChan := make(chan os.Signal, 1)
	signal.Notify(exitChan, syscall.SIGINT, syscall.SIGTERM)
	<-exitChan
	client.Disconnect()
}

// ownUser is the user part of the linked number, empty when nothing is linked.
func ownUser(client *whatsmeow.Client) string {
	if id := client.Store.ID; id != nil {
		return id.User
	}
	return ""
}

// GetChatName determines the appropriate name for a chat based on JID and other info
func GetChatName(client *whatsmeow.Client, messageStore *MessageStore, jid types.JID, chatJID string, conversation interface{}, sender string, logger waLog.Logger) string {
	// First, check if chat already exists in database with a name
	var existingName string
	err := messageStore.db.QueryRow("SELECT name FROM chats WHERE jid = ?", chatJID).Scan(&existingName)
	if err == nil && existingName != "" {
		// Chat exists with a name, use that
		logger.Infof("Using existing chat name for %s: %s", chatJID, existingName)
		return existingName
	}

	// Need to determine chat name
	var name string

	if jid.Server == "g.us" {
		// This is a group chat
		logger.Infof("Getting name for group: %s", chatJID)

		// Use conversation data if provided (from history sync)
		if conversation != nil {
			// Extract name from conversation if available
			// This uses type assertions to handle different possible types
			var displayName, convName *string
			// Try to extract the fields we care about regardless of the exact type
			v := reflect.ValueOf(conversation)
			if v.Kind() == reflect.Ptr && !v.IsNil() {
				v = v.Elem()

				// Try to find DisplayName field
				if displayNameField := v.FieldByName("DisplayName"); displayNameField.IsValid() && displayNameField.Kind() == reflect.Ptr && !displayNameField.IsNil() {
					dn := displayNameField.Elem().String()
					displayName = &dn
				}

				// Try to find Name field
				if nameField := v.FieldByName("Name"); nameField.IsValid() && nameField.Kind() == reflect.Ptr && !nameField.IsNil() {
					n := nameField.Elem().String()
					convName = &n
				}
			}

			// Use the name we found
			if displayName != nil && *displayName != "" {
				name = *displayName
			} else if convName != nil && *convName != "" {
				name = *convName
			}
		}

		// If we didn't get a name, try group info
		if name == "" {
			groupInfo, err := client.GetGroupInfo(context.Background(), jid)
			if err == nil && groupInfo.Name != "" {
				name = groupInfo.Name
			} else {
				// Fallback name for groups
				name = fmt.Sprintf("Group %s", jid.User)
			}
		}

		logger.Infof("Using group name: %s", name)
	} else {
		// This is an individual contact
		logger.Infof("Getting name for contact: %s", chatJID)

		// Just use contact info (full name)
		contact, err := client.Store.Contacts.GetContact(context.Background(), jid)
		if err == nil && contact.FullName != "" {
			name = contact.FullName
		} else if sender != "" {
			// Fallback to sender
			name = sender
		} else {
			// Last fallback to JID
			name = jid.User
		}

		logger.Infof("Using contact name: %s", name)
	}

	return name
}

// Handle history sync events
func handleHistorySync(client *whatsmeow.Client, messageStore *MessageStore, historySync *events.HistorySync, logger waLog.Logger) {
	fmt.Printf("Received history sync event with %d conversations\n", len(historySync.Data.Conversations))
	if historySync.Data.GetSyncType() == waHistorySyncProto.HistorySync_ON_DEMAND {
		n := 0
		for _, c := range historySync.Data.Conversations {
			n += len(c.Messages)
		}
		onDemandHistoryEvents.Add(1)
		onDemandHistoryMessages.Add(int64(n))
	}

	syncedCount := 0
	for _, conversation := range historySync.Data.Conversations {
		// Parse JID from the conversation
		if conversation.ID == nil {
			continue
		}

		chatJID := *conversation.ID

		// Try to parse the JID
		jid, err := types.ParseJID(chatJID)
		if err != nil {
			logger.Warnf("Failed to parse JID %s: %v", chatJID, err)
			continue
		}

		// Get appropriate chat name by passing the history sync conversation directly
		name := GetChatName(client, messageStore, jid, chatJID, conversation, "", logger)

		// Process messages
		messages := conversation.Messages
		if len(messages) > 0 {
			// Update chat with latest message timestamp
			latestMsg := messages[0]
			if latestMsg == nil || latestMsg.Message == nil {
				continue
			}

			// Get timestamp from message info
			timestamp := time.Time{}
			if ts := latestMsg.Message.GetMessageTimestamp(); ts != 0 {
				timestamp = time.Unix(int64(ts), 0)
			} else {
				continue
			}

			messageStore.StoreChat(chatJID, name, timestamp)

			// Store messages
			for _, msg := range messages {
				if msg == nil || msg.Message == nil {
					continue
				}

				// Extract text content
				content := messageText(msg.Message.Message)

				// Message ID (needed by extractMediaInfo below to keep media filenames
				// unique per message, not just per download-second)
				historyMsgID := ""
				if msg.Message.Key != nil && msg.Message.Key.ID != nil {
					historyMsgID = *msg.Message.Key.ID
				}

				if err := recordHistoryReactions(messageStore, chatJID, jid.User, ownUser(client), msg.Message); err != nil {
					logger.Warnf("Failed to store history reactions: %v", err)
				}

				// Extract media info
				var mediaType, filename, url string
				var mediaKey, fileSHA256, fileEncSHA256 []byte
				var fileLength uint64

				if msg.Message.Message != nil {
					mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength = extractMediaInfo(msg.Message.Message, historyMsgID)
				}

				// Log the message content for debugging
				logger.Infof("Message content: %v, Media Type: %v", content, mediaType)

				// Skip messages with no content and no media
				if content == "" && mediaType == "" {
					continue
				}

				// Determine sender
				var sender string
				isFromMe := false
				if msg.Message.Key != nil {
					if msg.Message.Key.FromMe != nil {
						isFromMe = *msg.Message.Key.FromMe
					}
					if !isFromMe && msg.Message.Key.Participant != nil && *msg.Message.Key.Participant != "" {
						sender = *msg.Message.Key.Participant
					} else if isFromMe {
						sender = ownUser(client)
					} else {
						sender = jid.User
					}
				} else {
					sender = jid.User
				}

				// Store message
				msgID := ""
				if msg.Message.Key != nil && msg.Message.Key.ID != nil {
					msgID = *msg.Message.Key.ID
				}

				// Get message timestamp
				timestamp := time.Time{}
				if ts := msg.Message.GetMessageTimestamp(); ts != 0 {
					timestamp = time.Unix(int64(ts), 0)
				} else {
					continue
				}

				err = messageStore.StoreMessage(
					msgID,
					chatJID,
					sender,
					content,
					timestamp,
					isFromMe,
					mediaType,
					filename,
					url,
					mediaKey,
					fileSHA256,
					fileEncSHA256,
					fileLength,
				)
				if err == nil && mediaType != "" {
					senderJID := ""
					if msg.Message.Key != nil && !isFromMe && strings.Contains(msg.Message.Key.GetParticipant(), "@") {
						senderJID = msg.Message.Key.GetParticipant()
					}
					directPath, mimeType := extractMediaExtras(msg.Message.Message)
					if err := messageStore.SetMediaExtras(msgID, chatJID, senderJID, directPath, mimeType); err != nil {
						logger.Warnf("Failed to store media details: %v", err)
					}
					archiver.enqueue(msgID, chatJID)
				}
				if err != nil {
					logger.Warnf("Failed to store history message: %v", err)
				} else {
					syncedCount++
					// Log successful message storage
					if mediaType != "" {
						logger.Infof("Stored message: [%s] %s -> %s: [%s: %s] %s",
							timestamp.Format("2006-01-02 15:04:05"), sender, chatJID, mediaType, filename, content)
					} else {
						logger.Infof("Stored message: [%s] %s -> %s: %s",
							timestamp.Format("2006-01-02 15:04:05"), sender, chatJID, content)
					}
				}
			}
		}
	}

	fmt.Printf("History sync complete. Stored %d messages.\n", syncedCount)
}

// Request history sync from the server
func requestHistorySync(client *whatsmeow.Client) {
	if client == nil {
		fmt.Println("Client is not initialized. Cannot request history sync.")
		return
	}

	if !client.IsConnected() {
		fmt.Println("Client is not connected. Please ensure you are connected to WhatsApp first.")
		return
	}

	if client.Store.ID == nil {
		fmt.Println("Client is not logged in. Please scan the QR code first.")
		return
	}

	// Build and send a history sync request
	historyMsg := client.BuildHistorySyncRequest(nil, 100)
	if historyMsg == nil {
		fmt.Println("Failed to build history sync request.")
		return
	}

	_, err := client.SendMessage(context.Background(), types.JID{
		Server: "s.whatsapp.net",
		User:   "status",
	}, historyMsg)

	if err != nil {
		fmt.Printf("Failed to request history sync: %v\n", err)
	} else {
		fmt.Println("History sync requested. Waiting for server response...")
	}
}

// analyzeOggOpus tries to extract duration and generate a simple waveform from an Ogg Opus file
func analyzeOggOpus(data []byte) (duration uint32, waveform []byte, err error) {
	// Try to detect if this is a valid Ogg file by checking for the "OggS" signature
	// at the beginning of the file
	if len(data) < 4 || string(data[0:4]) != "OggS" {
		return 0, nil, fmt.Errorf("not a valid Ogg file (missing OggS signature)")
	}

	// Parse Ogg pages to find the last page with a valid granule position
	var lastGranule uint64
	var sampleRate uint32 = 48000 // Default Opus sample rate
	var preSkip uint16 = 0
	var foundOpusHead bool

	// Scan through the file looking for Ogg pages
	for i := 0; i < len(data); {
		// Check if we have enough data to read Ogg page header
		if i+27 >= len(data) {
			break
		}

		// Verify Ogg page signature
		if string(data[i:i+4]) != "OggS" {
			// Skip until next potential page
			i++
			continue
		}

		// Extract header fields
		granulePos := binary.LittleEndian.Uint64(data[i+6 : i+14])
		pageSeqNum := binary.LittleEndian.Uint32(data[i+18 : i+22])
		numSegments := int(data[i+26])

		// Extract segment table
		if i+27+numSegments >= len(data) {
			break
		}
		segmentTable := data[i+27 : i+27+numSegments]

		// Calculate page size
		pageSize := 27 + numSegments
		for _, segLen := range segmentTable {
			pageSize += int(segLen)
		}

		// Check if we're looking at an OpusHead packet (should be in first few pages)
		if !foundOpusHead && pageSeqNum <= 1 {
			// Look for "OpusHead" marker in this page
			pageData := data[i : i+pageSize]
			headPos := bytes.Index(pageData, []byte("OpusHead"))
			if headPos >= 0 && headPos+12 < len(pageData) {
				// Found OpusHead, extract sample rate and pre-skip
				// OpusHead format: Magic(8) + Version(1) + Channels(1) + PreSkip(2) + SampleRate(4) + ...
				headPos += 8 // Skip "OpusHead" marker
				// PreSkip is 2 bytes at offset 10
				if headPos+12 <= len(pageData) {
					preSkip = binary.LittleEndian.Uint16(pageData[headPos+10 : headPos+12])
					sampleRate = binary.LittleEndian.Uint32(pageData[headPos+12 : headPos+16])
					foundOpusHead = true
					fmt.Printf("Found OpusHead: sampleRate=%d, preSkip=%d\n", sampleRate, preSkip)
				}
			}
		}

		// Keep track of last valid granule position
		if granulePos != 0 {
			lastGranule = granulePos
		}

		// Move to next page
		i += pageSize
	}

	if !foundOpusHead {
		fmt.Println("Warning: OpusHead not found, using default values")
	}

	// Calculate duration based on granule position
	if lastGranule > 0 {
		// Formula for duration: (lastGranule - preSkip) / sampleRate
		durationSeconds := float64(lastGranule-uint64(preSkip)) / float64(sampleRate)
		duration = uint32(math.Ceil(durationSeconds))
		fmt.Printf("Calculated Opus duration from granule: %f seconds (lastGranule=%d)\n",
			durationSeconds, lastGranule)
	} else {
		// Fallback to rough estimation if granule position not found
		fmt.Println("Warning: No valid granule position found, using estimation")
		durationEstimate := float64(len(data)) / 2000.0 // Very rough approximation
		duration = uint32(durationEstimate)
	}

	// Make sure we have a reasonable duration (at least 1 second, at most 300 seconds)
	if duration < 1 {
		duration = 1
	} else if duration > 300 {
		duration = 300
	}

	// Generate waveform
	waveform = placeholderWaveform(duration)

	fmt.Printf("Ogg Opus analysis: size=%d bytes, calculated duration=%d sec, waveform=%d bytes\n",
		len(data), duration, len(waveform))

	return duration, waveform, nil
}

// min returns the smaller of x or y
func min(x, y int) int {
	if x < y {
		return x
	}
	return y
}

// placeholderWaveform generates a synthetic waveform for WhatsApp voice messages
// that appears natural with some variability based on the duration
func placeholderWaveform(duration uint32) []byte {
	// WhatsApp expects a 64-byte waveform for voice messages
	const waveformLength = 64
	waveform := make([]byte, waveformLength)

	// Seed the random number generator for consistent results with the same duration
	rand.Seed(int64(duration))

	// Create a more natural looking waveform with some patterns and variability
	// rather than completely random values

	// Base amplitude and frequency - longer messages get faster frequency
	baseAmplitude := 35.0
	frequencyFactor := float64(min(int(duration), 120)) / 30.0

	for i := range waveform {
		// Position in the waveform (normalized 0-1)
		pos := float64(i) / float64(waveformLength)

		// Create a wave pattern with some randomness
		// Use multiple sine waves of different frequencies for more natural look
		val := baseAmplitude * math.Sin(pos*math.Pi*frequencyFactor*8)
		val += (baseAmplitude / 2) * math.Sin(pos*math.Pi*frequencyFactor*16)

		// Add some randomness to make it look more natural
		val += (rand.Float64() - 0.5) * 15

		// Add some fade-in and fade-out effects
		fadeInOut := math.Sin(pos * math.Pi)
		val = val * (0.7 + 0.3*fadeInOut)

		// Center around 50 (typical voice baseline)
		val = val + 50

		// Ensure values stay within WhatsApp's expected range (0-100)
		if val < 0 {
			val = 0
		} else if val > 100 {
			val = 100
		}

		waveform[i] = byte(val)
	}

	return waveform
}
