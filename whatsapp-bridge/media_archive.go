package main

// The media archive: every picture, video, voice note, sticker and document of every chat
// is downloaded to this server when the message arrives (or is sent, or comes in with a
// history sync) and kept there. After that, opening the file never depends on WhatsApp.
//
// WhatsApp keeps an uploaded file on its servers for a limited time only. Once it is gone
// there, the only route left is the media-retry protocol: the bridge asks the PHONE to
// upload the file again, which works while the file is still on the phone. A file that is
// gone from WhatsApp's servers and from the phone cannot be fetched by any linked device.

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/proto/waMmsRetry"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.mau.fi/whatsmeow/util/cbcutil"
	"go.mau.fi/whatsmeow/util/hkdfutil"
)

// Archive states of a media message (column archive_state).
const (
	archStored  = "stored"  // the file is on disk (local_path)
	archPending = "pending" // not fetched yet, or a failure that can pass (phone offline, network)
	archMissing = "missing" // cannot be fetched; archive_reason says why
)

// Reasons (column archive_reason) for a message that is not stored.
const (
	reasonNoKey         = "no_media_key"    // the message came without the data needed to fetch or decrypt its file
	reasonNotOnPhone    = "not_on_phone"    // gone from WhatsApp's servers and the phone says it no longer has the file
	reasonPhoneNoAnswer = "phone_no_answer" // gone from WhatsApp's servers and the phone did not answer the re-upload request
	reasonPhoneError    = "phone_error"     // the phone answered the re-upload request with an error
	reasonDownload      = "download_failed" // the download itself failed for another reason (network, bad data)
	reasonNotConnected  = "not_connected"   // the bridge was not connected to WhatsApp
)

var mediaArchiveColumns = []string{
	"sender_jid TEXT",
	"direct_path TEXT",
	"mime_type TEXT",
	"local_path TEXT",
	"archived_at TIMESTAMP",
	"archive_state TEXT",
	"archive_reason TEXT",
	"archive_error TEXT",
	"archive_attempts INTEGER NOT NULL DEFAULT 0",
	"archive_last_try TIMESTAMP",
	"retry_secret BLOB", // extra key the phone sent with a re-upload answer (never logged)
	"retry_answer TEXT",
	"resend_answer TEXT", // how the phone's own copy of the message differs from the stored one // what the phone's last re-upload answer carried: "extra key: N bytes" or "no extra key"
}

// migrateMediaArchive adds the archive columns to an existing messages table.
func migrateMediaArchive(db *sql.DB) error {
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS media_key_history (
		id TEXT, chat_jid TEXT, media_key BLOB, file_sha256 BLOB, file_enc_sha256 BLOB, direct_path TEXT, replaced_at TIMESTAMP)`); err != nil {
		return err
	}
	for _, col := range mediaArchiveColumns {
		if _, err := db.Exec("ALTER TABLE messages ADD COLUMN " + col); err != nil &&
			!strings.Contains(err.Error(), "duplicate column name") {
			return fmt.Errorf("add column %q: %v", col, err)
		}
	}
	_, err := db.Exec("CREATE INDEX IF NOT EXISTS idx_messages_archive ON messages (archive_state) WHERE media_type IS NOT NULL AND media_type <> ''")
	return err
}

// unwrapMessage returns the message inside the wrappers WhatsApp puts around some media
// (disappearing messages, view once, a document with a caption).
func unwrapMessage(msg *waProto.Message) *waProto.Message {
	for i := 0; i < 5 && msg != nil; i++ {
		var inner *waProto.Message
		switch {
		case msg.GetEphemeralMessage().GetMessage() != nil:
			inner = msg.GetEphemeralMessage().GetMessage()
		case msg.GetViewOnceMessage().GetMessage() != nil:
			inner = msg.GetViewOnceMessage().GetMessage()
		case msg.GetViewOnceMessageV2().GetMessage() != nil:
			inner = msg.GetViewOnceMessageV2().GetMessage()
		case msg.GetViewOnceMessageV2Extension().GetMessage() != nil:
			inner = msg.GetViewOnceMessageV2Extension().GetMessage()
		case msg.GetDocumentWithCaptionMessage().GetMessage() != nil:
			inner = msg.GetDocumentWithCaptionMessage().GetMessage()
		}
		if inner == nil {
			return msg
		}
		msg = inner
	}
	return msg
}

// extractMediaExtras returns the direct path and MIME type of a media message.
func extractMediaExtras(msg *waProto.Message) (directPath, mimeType string) {
	msg = unwrapMessage(msg)
	if msg == nil {
		return "", ""
	}
	switch {
	case msg.GetImageMessage() != nil:
		return msg.GetImageMessage().GetDirectPath(), msg.GetImageMessage().GetMimetype()
	case msg.GetVideoMessage() != nil:
		return msg.GetVideoMessage().GetDirectPath(), msg.GetVideoMessage().GetMimetype()
	case msg.GetPtvMessage() != nil:
		return msg.GetPtvMessage().GetDirectPath(), msg.GetPtvMessage().GetMimetype()
	case msg.GetAudioMessage() != nil:
		return msg.GetAudioMessage().GetDirectPath(), msg.GetAudioMessage().GetMimetype()
	case msg.GetDocumentMessage() != nil:
		return msg.GetDocumentMessage().GetDirectPath(), msg.GetDocumentMessage().GetMimetype()
	case msg.GetStickerMessage() != nil:
		return msg.GetStickerMessage().GetDirectPath(), msg.GetStickerMessage().GetMimetype()
	}
	return "", ""
}

// SetMediaExtras stores what StoreMessage does not carry: the sender's full JID, the
// direct path and the MIME type. Empty values never overwrite stored ones.
func (store *MessageStore) SetMediaExtras(id, chatJID, senderJID, directPath, mimeType string) error {
	_, err := store.db.Exec(
		`UPDATE messages SET
			sender_jid = CASE WHEN ? <> '' THEN ? ELSE sender_jid END,
			direct_path = CASE WHEN ? <> '' THEN ? ELSE direct_path END,
			mime_type = CASE WHEN ? <> '' THEN ? ELSE mime_type END
		WHERE id = ? AND chat_jid = ?`,
		senderJID, senderJID, directPath, directPath, mimeType, mimeType, id, chatJID,
	)
	return err
}

// archiveFileName is the name a message's file gets on disk. Documents carry a name the
// sender chose, which two messages can share, so the message id goes in front.
func archiveFileName(mediaType, filename, messageID string) string {
	base := filepath.Base(filename)
	if base == "." || base == "/" || base == "" {
		base = "file"
	}
	if mediaType == "document" {
		return sanitizeMessageIDForFilename(messageID) + "_" + base
	}
	return base
}

func chatDirName(chatJID string) string {
	return unsafeChatDirChars.Replace(chatJID)
}

var unsafeChatDirChars = strings.NewReplacer(":", "_", "/", "_", "\\", "_", "..", "_")

func waMediaTypeFor(mediaType string) (whatsmeow.MediaType, bool) {
	switch mediaType {
	case "image", "sticker":
		return whatsmeow.MediaImage, true
	case "video":
		return whatsmeow.MediaVideo, true
	case "audio":
		return whatsmeow.MediaAudio, true
	case "document":
		return whatsmeow.MediaDocument, true
	}
	return "", false
}

// retryTarget is one way to name a message in a re-upload request to the phone.
type retryTarget struct {
	Chat   types.JID
	Sender types.JID // only used in groups
}

// retryTargets lists the ways a message may have to be named for the phone to find it.
// WhatsApp names people by phone number or by a second id (LID), and which one a chat
// uses is not stored for older messages, so every plausible form is tried in turn.
// altChat is the same private chat under its other id (zero when unknown).
func retryTargets(chat, altChat types.JID, isFromMe bool, sender, senderJID string, ownPN, ownLID types.JID) []retryTarget {
	chats := []types.JID{chat}
	if !altChat.IsEmpty() && altChat != chat {
		chats = append(chats, altChat)
	}
	if chat.Server != types.GroupServer {
		out := make([]retryTarget, 0, len(chats))
		for _, c := range chats {
			out = append(out, retryTarget{Chat: c})
		}
		return out
	}

	var senders []types.JID
	add := func(j types.JID) {
		if j.IsEmpty() || j.User == "" {
			return
		}
		j = j.ToNonAD()
		for _, have := range senders {
			if have == j {
				return
			}
		}
		senders = append(senders, j)
	}
	if isFromMe {
		add(ownPN)
		add(ownLID)
	} else {
		for _, raw := range []string{senderJID, sender} {
			if strings.Contains(raw, "@") {
				if j, err := types.ParseJID(raw); err == nil {
					add(j)
				}
			}
		}
		bare := sender
		if i := strings.IndexAny(bare, "@:"); i >= 0 {
			bare = bare[:i]
		}
		if bare != "" {
			add(types.NewJID(bare, types.DefaultUserServer))
			add(types.NewJID(bare, types.HiddenUserServer))
		}
	}
	out := make([]retryTarget, 0, len(senders))
	for _, s := range senders {
		out = append(out, retryTarget{Chat: chat, Sender: s})
	}
	return out
}

// mediaRow is what the archive needs to know about one media message.
type mediaRow struct {
	ID, ChatJID                   string
	MediaType, Filename           string
	URL, DirectPath, MimeType     string
	MediaKey, SHA256, EncSHA256   []byte
	FileLength                    uint64
	IsFromMe                      bool
	Sender, SenderJID             string
	LocalPath, State, Reason, Err string
	Attempts                      int
	RetrySecret                   []byte
	RetryAnswer                   string
	ResendAnswer                  string
}

func (store *MessageStore) loadMediaRow(id, chatJID string) (*mediaRow, error) {
	r := &mediaRow{ID: id, ChatJID: chatJID}
	var mediaType, filename, url, directPath, mime, sender, senderJID, localPath, state, reason, errText sql.NullString
	var length sql.NullInt64
	var fromMe sql.NullBool
	err := store.db.QueryRow(
		`SELECT media_type, filename, url, direct_path, mime_type, media_key, file_sha256, file_enc_sha256, file_length,
			is_from_me, sender, sender_jid, local_path, archive_state, archive_reason, archive_error, archive_attempts, retry_secret, COALESCE(retry_answer, ''), COALESCE(resend_answer, '')
		FROM messages WHERE id = ? AND chat_jid = ?`, id, chatJID,
	).Scan(&mediaType, &filename, &url, &directPath, &mime, &r.MediaKey, &r.SHA256, &r.EncSHA256, &length,
		&fromMe, &sender, &senderJID, &localPath, &state, &reason, &errText, &r.Attempts, &r.RetrySecret, &r.RetryAnswer, &r.ResendAnswer)
	if err != nil {
		return nil, err
	}
	r.MediaType, r.Filename, r.URL, r.DirectPath, r.MimeType = mediaType.String, filename.String, url.String, directPath.String, mime.String
	r.Sender, r.SenderJID, r.LocalPath = sender.String, senderJID.String, localPath.String
	r.State, r.Reason, r.Err = state.String, reason.String, errText.String
	r.IsFromMe = fromMe.Bool
	if length.Int64 > 0 {
		r.FileLength = uint64(length.Int64)
	}
	return r, nil
}

func (store *MessageStore) markStored(id, chatJID, localPath, directPath string) error {
	_, err := store.db.Exec(
		`UPDATE messages SET local_path = ?, archived_at = ?, archive_state = ?, archive_reason = NULL, archive_error = NULL,
			archive_attempts = archive_attempts + 1, archive_last_try = ?,
			direct_path = CASE WHEN ? <> '' THEN ? ELSE direct_path END
		WHERE id = ? AND chat_jid = ?`,
		localPath, time.Now().UTC(), archStored, time.Now().UTC(), directPath, directPath, id, chatJID,
	)
	return err
}

func (store *MessageStore) markNotStored(id, chatJID, state, reason, errText string) error {
	if len(errText) > 1200 {
		errText = errText[:1200]
	}
	_, err := store.db.Exec(
		`UPDATE messages SET archive_state = ?, archive_reason = ?, archive_error = ?,
			archive_attempts = archive_attempts + 1, archive_last_try = ?
		WHERE id = ? AND chat_jid = ? AND (local_path IS NULL OR local_path = '')`,
		state, reason, errText, time.Now().UTC(), id, chatJID,
	)
	return err
}

// mediaError is a failed fetch with the state and reason to record.
type mediaError struct {
	State, Reason string
	Err           error
}

func (e *mediaError) Error() string { return fmt.Sprintf("%s (%s): %v", e.State, e.Reason, e.Err) }

// isExpiredDownload says whether the download failed because WhatsApp's servers no
// longer have the file (or refuse the old link), the case a phone re-upload can fix.
func isExpiredDownload(err error) bool {
	return errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith403) ||
		errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith404) ||
		errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith410)
}

type mediaRef struct{ ID, ChatJID string }

// mediaArchiver downloads media in the background, one file at a time.
type mediaArchiver struct {
	client *whatsmeow.Client
	store  *MessageStore
	root   string // directory that holds one folder per chat

	live     chan mediaRef // new messages, served first
	backfill chan mediaRef // older messages found by a sweep

	fetchMu sync.Mutex // one fetch at a time: the phone answers re-upload requests one by one

	sweeping        atomic.Bool
	sweepDone       atomic.Int64
	sweepTotal      atomic.Int64
	noAnswerStreak  atomic.Int64
	unopenedStreak  atomic.Int64 // re-uploaded files in a row that did not open
	phoneQuietUntil atomic.Int64 // unix seconds; no re-upload requests before this time

	retryTimeout time.Duration
	// download, rawDownload and requestRetry are fields so tests can replace WhatsApp.
	download     func(ctx context.Context, directPath string, row *mediaRow, mt whatsmeow.MediaType) ([]byte, error)
	rawDownload  func(ctx context.Context, directPath string, mt whatsmeow.MediaType) ([]byte, error)
	plainGet     func(ctx context.Context, directPath string) ([]byte, error)
	requestRetry func(ctx context.Context, row *mediaRow, target retryTarget) (*waMmsRetry.MediaRetryNotification, error)
	connected    func() bool
	targets      func(row *mediaRow) []retryTarget
	requestCopy  func(ctx context.Context, row *mediaRow, target retryTarget) (*events.Message, error)
}

var archiver *mediaArchiver

func newMediaArchiver(client *whatsmeow.Client, store *MessageStore, root string) *mediaArchiver {
	a := &mediaArchiver{
		client:       client,
		store:        store,
		root:         root,
		live:         make(chan mediaRef, 4096),
		backfill:     make(chan mediaRef, 64),
		retryTimeout: 30 * time.Second,
	}
	a.download = func(ctx context.Context, directPath string, row *mediaRow, mt whatsmeow.MediaType) ([]byte, error) {
		return client.DownloadMediaWithPath(ctx, directPath, row.EncSHA256, row.SHA256, row.MediaKey, mt, "", false)
	}
	a.rawDownload = func(ctx context.Context, directPath string, mt whatsmeow.MediaType) ([]byte, error) {
		// No key and no checksums: the library hands back the bytes as they are on the server.
		return client.DownloadMediaWithPath(ctx, directPath, nil, nil, nil, mt, "", true)
	}
	a.plainGet = plainDownload
	a.requestRetry = a.askPhone
	a.requestCopy = a.askPhoneForCopy
	a.connected = func() bool { return client.IsConnected() && client.IsLoggedIn() }
	a.targets = a.targetsFor
	return a
}

// enqueue asks for a new message's file to be stored. It never blocks the event loop.
func (a *mediaArchiver) enqueue(id, chatJID string) {
	if a == nil || id == "" {
		return
	}
	select {
	case a.live <- mediaRef{id, chatJID}:
	default:
		// Queue full (a large history sync): the next sweep picks the message up.
	}
}

// run serves the queues until ctx ends: new messages first, then the backlog.
func (a *mediaArchiver) run(ctx context.Context) {
	for {
		var ref mediaRef
		select {
		case <-ctx.Done():
			return
		case ref = <-a.live:
		default:
			select {
			case <-ctx.Done():
				return
			case ref = <-a.live:
			case ref = <-a.backfill:
			}
		}
		// After three files in a row that the phone uploaded again and that did not open,
		// the background run stops asking the phone (each request makes it upload a file
		// for nothing). A fetch asked for by hand still asks.
		if _, err := a.fetch(ctx, ref.ID, ref.ChatJID, a.unopenedStreak.Load() < 3); err != nil {
			fmt.Printf("media archive: %s in %s not stored: %v\n", ref.ID, ref.ChatJID, err)
		}
	}
}

// runSweeps starts a sweep shortly after start and then every interval.
func (a *mediaArchiver) runSweeps(ctx context.Context, first, interval time.Duration) {
	timer := time.NewTimer(first)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			a.sweep(ctx, false, "")
			timer.Reset(interval)
		}
	}
}

// sweep queues every media message that has no stored file. Without force it leaves out
// the ones already known to be gone for good and slows down on ones that keep failing.
// It returns how many messages it queued, or -1 when a sweep is already running.
func (a *mediaArchiver) sweep(ctx context.Context, force bool, chatJID string) int {
	if !a.sweeping.CompareAndSwap(false, true) {
		return -1
	}
	if n := a.adoptExisting(); n > 0 {
		fmt.Printf("media archive: %d files that were already on disk are now linked to their messages\n", n)
	}
	query := `SELECT id, chat_jid FROM messages
		WHERE media_type IS NOT NULL AND media_type <> '' AND (local_path IS NULL OR local_path = '')`
	args := []interface{}{}
	if !force {
		query += ` AND (archive_state IS NULL OR archive_state = ?)
			AND (archive_attempts < 20 OR archive_last_try IS NULL OR archive_last_try < ?)
			AND NOT (archive_reason = ? AND archive_attempts >= 3)`
		args = append(args, archPending, time.Now().UTC().Add(-24*time.Hour), reasonDownload)
	}
	if chatJID != "" {
		query += ` AND chat_jid = ?`
		args = append(args, chatJID)
	}
	query += ` ORDER BY timestamp DESC`

	var refs []mediaRef
	rows, err := a.store.db.Query(query, args...)
	if err == nil {
		for rows.Next() {
			var r mediaRef
			if rows.Scan(&r.ID, &r.ChatJID) == nil {
				refs = append(refs, r)
			}
		}
		rows.Close()
	} else {
		fmt.Printf("media archive: sweep query failed: %v\n", err)
	}
	a.sweepDone.Store(0)
	a.sweepTotal.Store(int64(len(refs)))
	go func() {
		defer a.sweeping.Store(false)
		for _, r := range refs {
			select {
			case <-ctx.Done():
				return
			case a.backfill <- r:
				a.sweepDone.Add(1)
			}
		}
		if len(refs) > 0 {
			fmt.Printf("media archive: sweep queued %d messages\n", len(refs))
		}
	}()
	return len(refs)
}

// fetch makes sure the file of one message is on disk and returns its absolute path.
// With askPhone it requests a re-upload from the phone when WhatsApp's servers no longer
// have the file.
func (a *mediaArchiver) fetch(ctx context.Context, id, chatJID string, askPhone bool) (string, error) {
	a.fetchMu.Lock()
	defer a.fetchMu.Unlock()

	row, err := a.store.loadMediaRow(id, chatJID)
	if err != nil {
		return "", fmt.Errorf("message not found: %v", err)
	}
	if row.MediaType == "" {
		return "", fmt.Errorf("not a media message")
	}

	// Already stored?
	if row.LocalPath != "" {
		abs := filepath.Join(a.root, row.LocalPath)
		if st, err := os.Stat(abs); err == nil && st.Size() > 0 {
			return abs, nil
		}
	}
	chatDir := chatDirName(chatJID)
	rel := filepath.Join(chatDir, archiveFileName(row.MediaType, row.Filename, id))
	abs := filepath.Join(a.root, rel)
	if row.MediaType != "document" { // files fetched on demand before the archive existed
		if st, err := os.Stat(abs); err == nil && st.Size() > 0 {
			return abs, a.store.markStored(id, chatJID, rel, "")
		}
	}

	fail := func(state, reason string, cause error) (string, error) {
		_ = a.store.markNotStored(id, chatJID, state, reason, cause.Error())
		return "", &mediaError{State: state, Reason: reason, Err: cause}
	}

	mt, ok := waMediaTypeFor(row.MediaType)
	if !ok {
		return fail(archMissing, reasonNoKey, fmt.Errorf("unsupported media type %q", row.MediaType))
	}
	directPath := row.DirectPath
	if directPath == "" && row.URL != "" {
		directPath = extractDirectPathFromURL(row.URL)
	}
	if !a.connected() {
		return fail(archPending, reasonNotConnected, errors.New("not connected to WhatsApp"))
	}

	var data []byte
	var dlErr error
	if len(row.MediaKey) == 0 {
		// No key: either the file is not encrypted (channels) and its link gives the file
		// as it is, or the key never reached this device and nothing can decrypt it.
		if !strings.HasPrefix(directPath, "/") {
			return fail(archMissing, reasonNoKey, errors.New("the message came without a media key and without a link"))
		}
		data, dlErr = a.rawDownload(ctx, directPath, mt)
		if dlErr == nil && len(row.SHA256) == 32 && sha256.Sum256(data) != *(*[32]byte)(row.SHA256) {
			dlErr = errors.New("the link returned data that is not the file (it is encrypted and the key is not stored)")
		}
		if dlErr != nil {
			return fail(archMissing, reasonNoKey, fmt.Errorf("the message came without a media key; fetching its link as an unencrypted file failed: %v", dlErr))
		}
	} else if strings.HasPrefix(directPath, "/") {
		if len(row.EncSHA256) == 32 {
			data, dlErr = a.download(ctx, directPath, row, mt)
		} else {
			dlErr = whatsmeow.ErrInvalidMediaEncSHA256 // no server checksum stored: decrypt and check here
		}
		if errors.Is(dlErr, whatsmeow.ErrInvalidMediaEncSHA256) {
			// The file on the server is another upload than the one the message names.
			data, dlErr = a.downloadReuploaded(ctx, directPath, row, mt)
			if dlErr != nil && row.RetryAnswer == "" {
				// What the phone's answer carried besides the link was never recorded
				// for this message: ask once more so it is.
				dlErr = fmt.Errorf("%w (%v)", whatsmeow.ErrMediaDownloadFailedWith404, dlErr)
			}
		}
	} else {
		dlErr = whatsmeow.ErrMediaDownloadFailedWith404 // no link at all: only the phone can help
	}

	freshPath := ""
	if dlErr != nil && !isExpiredDownload(dlErr) && askPhone && len(row.MediaKey) > 0 {
		// The file is on the server but does not open with the stored key.
		if copyData, note := a.tryPhoneCopy(ctx, row, mt); copyData != nil {
			data, dlErr = copyData, nil
		} else if note != "" {
			dlErr = fmt.Errorf("%v; %s", dlErr, note)
		}
	}
	if dlErr != nil {
		if !isExpiredDownload(dlErr) {
			return fail(archPending, reasonDownload, dlErr)
		}
		if !askPhone {
			return fail(archPending, reasonPhoneNoAnswer, fmt.Errorf("WhatsApp's servers no longer have the file (%v); the phone was not asked", dlErr))
		}
		if until := a.phoneQuietUntil.Load(); time.Now().Unix() < until {
			return fail(archPending, reasonPhoneNoAnswer, fmt.Errorf("WhatsApp's servers no longer have the file (%v); the phone did not answer earlier requests, next try after %s",
				dlErr, time.Unix(until, 0).UTC().Format(time.RFC3339)))
		}
		notif, state, reason, retryErr := a.reupload(ctx, row)
		if retryErr != nil {
			return fail(state, reason, fmt.Errorf("WhatsApp's servers no longer have the file (%v); %v", dlErr, retryErr))
		}
		freshPath = notif.GetDirectPath()
		// Keep the new link at once: if the download fails, the next try uses it
		// instead of making the phone upload the file a second time.
		secret := notif.GetMessageSecret()
		answer := "no extra key"
		if len(secret) > 0 {
			answer = fmt.Sprintf("extra key: %d bytes", len(secret))
		}
		if unknown := notif.ProtoReflect().GetUnknown(); len(unknown) > 0 {
			answer += fmt.Sprintf("; %d bytes of fields this program does not know", len(unknown))
		}
		_, _ = a.store.db.Exec("UPDATE messages SET direct_path = ?, retry_secret = ?, retry_answer = ? WHERE id = ? AND chat_jid = ?",
			freshPath, secret, answer, id, chatJID)
		row.RetrySecret, row.RetryAnswer = secret, answer
		data, dlErr = a.downloadReuploaded(ctx, freshPath, row, mt)
		if dlErr != nil {
			row.DirectPath = freshPath
			if copyData, note := a.tryPhoneCopy(ctx, row, mt); copyData != nil {
				data, dlErr = copyData, nil
			} else if note != "" {
				dlErr = fmt.Errorf("%v; %s", dlErr, note)
			}
		}
		if dlErr != nil {
			a.unopenedStreak.Add(1)
			return fail(archPending, reasonDownload, fmt.Errorf("the phone uploaded the file again but the download failed: %v", dlErr))
		}
		a.unopenedStreak.Store(0)
	}
	if len(data) == 0 {
		return fail(archPending, reasonDownload, errors.New("the download returned an empty file"))
	}

	if err := os.MkdirAll(filepath.Join(a.root, chatDir), 0o755); err != nil {
		return fail(archPending, reasonDownload, fmt.Errorf("create chat folder: %v", err))
	}
	tmp := abs + ".part"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return fail(archPending, reasonDownload, fmt.Errorf("write file: %v", err))
	}
	if err := os.Rename(tmp, abs); err != nil {
		return fail(archPending, reasonDownload, fmt.Errorf("write file: %v", err))
	}
	if err := a.store.markStored(id, chatJID, rel, freshPath); err != nil {
		return "", err
	}
	return abs, nil
}

// downloadReuploaded fetches a file the phone uploaded again. The new upload is encrypted
// with the same key but is not the same bytes on the server, so the checksum of the old
// upload that the message carries does not fit it (the library refuses the file for that).
// The file is decrypted here instead and accepted only when the decrypted file has the
// checksum the message names, so a wrong or damaged file is never stored.
func (a *mediaArchiver) downloadReuploaded(ctx context.Context, directPath string, row *mediaRow, mt whatsmeow.MediaType) ([]byte, error) {
	// Two ways to get the bytes: through the library (which adds its own parameters to
	// the link) and the link exactly as the phone gave it. The first one that yields the
	// right file wins; what each returned is kept for the error text.
	sources := []struct {
		name string
		get  func() ([]byte, error)
	}{
		{"library", func() ([]byte, error) { return a.rawDownload(ctx, directPath, mt) }},
		{"plain link", func() ([]byte, error) { return a.plainGet(ctx, directPath) }},
	}
	var notes []string
	for _, src := range sources {
		if src.get == nil {
			continue
		}
		raw, err := src.get()
		if err != nil {
			notes = append(notes, fmt.Sprintf("%s: %v", src.name, err))
			continue
		}
		data, err := openMedia(raw, row.MediaKey, mt, row.SHA256)
		if err == nil {
			return data, nil
		}
		// The phone may send an extra key with its answer; try it as the file's key.
		// Only a result with the message's own file checksum is ever accepted.
		if len(row.RetrySecret) > 0 && len(row.SHA256) == 32 {
			if data, kerr := openMedia(raw, row.RetrySecret, mt, row.SHA256); kerr == nil {
				return data, nil
			}
		}
		head := raw
		if len(head) > 8 {
			head = head[:8]
		}
		notes = append(notes, fmt.Sprintf("%s: %v (got %d bytes, starts %x; the message says the file is %d bytes, so %d encrypted)",
			src.name, err, len(raw), head, row.FileLength, (row.FileLength/16+1)*16+10))
	}
	answer := row.RetryAnswer
	if answer == "" {
		answer = "not recorded"
	}
	return nil, fmt.Errorf("%s; link has parameters: %v; phone's answer: %s", strings.Join(notes, "; "), strings.Contains(directPath, "?"), answer)
}

// plainDownload fetches a direct path exactly as given, without the library's parameters.
func plainDownload(ctx context.Context, directPath string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://mmg.whatsapp.net"+directPath, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Origin", "https://web.whatsapp.com")
	req.Header.Set("Referer", "https://web.whatsapp.com/")
	resp, err := (&http.Client{Timeout: 5 * time.Minute}).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return io.ReadAll(resp.Body)
}

// openMedia turns downloaded bytes into the file. The file's own SHA-256 (from the
// message) is the proof, so every reading of the bytes is tried and only a result with
// that checksum is accepted: encrypted with the MAC at the end (the normal form),
// encrypted without a valid MAC, or not encrypted at all.
func openMedia(raw, mediaKey []byte, mt whatsmeow.MediaType, fileSHA256 []byte) ([]byte, error) {
	data, err := decryptMedia(raw, mediaKey, mt, fileSHA256)
	if err == nil {
		return data, nil
	}
	if len(fileSHA256) != 32 {
		return nil, err // nothing to prove another reading with
	}
	want := *(*[32]byte)(fileSHA256)
	if sha256.Sum256(raw) == want {
		return raw, nil
	}
	keys := hkdfutil.SHA256(mediaKey, nil, []byte(mt), 112)
	iv, cipherKey := keys[:16], keys[16:48]
	for _, cut := range []int{10, 0} {
		if len(raw) <= cut || (len(raw)-cut)%16 != 0 {
			continue
		}
		if plain, derr := cbcutil.Decrypt(cipherKey, iv, append([]byte(nil), raw[:len(raw)-cut]...)); derr == nil && sha256.Sum256(plain) == want {
			return plain, nil
		}
	}
	return nil, err
}

// decryptMedia decrypts a WhatsApp media file as stored on the server (ciphertext plus a
// 10 byte MAC) and checks the result against the file's SHA-256 when one is given.
func decryptMedia(raw, mediaKey []byte, mt whatsmeow.MediaType, fileSHA256 []byte) ([]byte, error) {
	const macLen = 10
	if len(raw) <= macLen {
		return nil, errors.New("file too short")
	}
	keys := hkdfutil.SHA256(mediaKey, nil, []byte(mt), 112)
	iv, cipherKey, macKey := keys[:16], keys[16:48], keys[48:80]
	file, mac := raw[:len(raw)-macLen], raw[len(raw)-macLen:]
	h := hmac.New(sha256.New, macKey)
	h.Write(iv)
	h.Write(file)
	if !hmac.Equal(h.Sum(nil)[:macLen], mac) {
		return nil, errors.New("the file does not belong to this message's key (MAC mismatch)")
	}
	data, err := cbcutil.Decrypt(cipherKey, iv, append([]byte(nil), file...)) // Decrypt works in place
	if err != nil {
		return nil, fmt.Errorf("decrypt: %v", err)
	}
	if len(fileSHA256) == 32 && sha256.Sum256(data) != *(*[32]byte)(fileSHA256) {
		return nil, errors.New("the decrypted file does not have the checksum the message names")
	}
	return data, nil
}

// reupload asks the phone to upload the file again, trying every way the message can be
// named. It returns the state and reason to record when no try succeeds.
func (a *mediaArchiver) reupload(ctx context.Context, row *mediaRow) (*waMmsRetry.MediaRetryNotification, string, string, error) {
	targets := a.targets(row)
	if len(targets) == 0 {
		return nil, archPending, reasonPhoneError, errors.New("no way to name the message for the phone")
	}
	answered, notFound := 0, 0
	var lastErr error
	for _, t := range targets {
		notif, err := a.requestRetry(ctx, row, t)
		if err == nil {
			a.noAnswerStreak.Store(0)
			return notif, "", "", nil
		}
		lastErr = err
		if errors.Is(err, errPhoneNoAnswer) {
			continue
		}
		answered++
		if errors.Is(err, whatsmeow.ErrMediaNotAvailableOnPhone) {
			notFound++
		}
	}
	if answered == 0 {
		// Three messages in a row without any answer: the phone is offline. Stop asking
		// for a while so a backlog does not spend half a minute on every message.
		if a.noAnswerStreak.Add(1) >= 3 {
			a.phoneQuietUntil.Store(time.Now().Add(10 * time.Minute).Unix())
			a.noAnswerStreak.Store(0)
		}
		return nil, archPending, reasonPhoneNoAnswer, fmt.Errorf("the phone did not answer the request to upload it again (%d ways tried)", len(targets))
	}
	a.noAnswerStreak.Store(0)
	if notFound == answered {
		return nil, archMissing, reasonNotOnPhone, errors.New("the phone answered that it no longer has the file")
	}
	return nil, archPending, reasonPhoneError, fmt.Errorf("the phone answered with an error: %v", lastErr)
}

var errPhoneNoAnswer = errors.New("no answer from the phone")

// askPhone sends one re-upload request and waits for the phone's answer.
func (a *mediaArchiver) askPhone(ctx context.Context, row *mediaRow, target retryTarget) (*waMmsRetry.MediaRetryNotification, error) {
	respChan := make(chan *events.MediaRetry, 1)
	mediaRetryChans.Store(row.ID, respChan)
	defer mediaRetryChans.Delete(row.ID)

	info := &types.MessageInfo{
		ID: row.ID,
		MessageSource: types.MessageSource{
			Chat:     target.Chat,
			IsFromMe: row.IsFromMe,
			IsGroup:  target.Chat.Server == types.GroupServer,
			Sender:   target.Sender,
		},
	}
	if err := a.client.SendMediaRetryReceipt(ctx, info, row.MediaKey); err != nil {
		return nil, fmt.Errorf("send re-upload request: %w", err)
	}
	select {
	case evt := <-respChan:
		notif, err := whatsmeow.DecryptMediaRetryNotification(evt, row.MediaKey)
		if err != nil {
			return nil, err
		}
		switch notif.GetResult() {
		case waMmsRetry.MediaRetryNotification_SUCCESS:
			if !strings.HasPrefix(notif.GetDirectPath(), "/") {
				return nil, errors.New("the phone reported success without a new link")
			}
			return notif, nil
		case waMmsRetry.MediaRetryNotification_NOT_FOUND:
			return nil, whatsmeow.ErrMediaNotAvailableOnPhone
		default:
			return nil, fmt.Errorf("phone result %s", notif.GetResult())
		}
	case <-time.After(a.retryTimeout):
		return nil, errPhoneNoAnswer
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (a *mediaArchiver) targetsFor(row *mediaRow) []retryTarget {
	chat, err := types.ParseJID(row.ChatJID)
	if err != nil {
		return nil
	}
	var ownPN, ownLID, alt types.JID
	if a.client.Store.ID != nil {
		ownPN = a.client.Store.ID.ToNonAD()
	}
	ownLID = a.client.Store.GetLID().ToNonAD()
	if a.client.Store.LIDs != nil {
		switch chat.Server {
		case types.HiddenUserServer:
			alt, _ = a.client.Store.LIDs.GetPNForLID(context.Background(), chat)
		case types.DefaultUserServer:
			alt, _ = a.client.Store.LIDs.GetLIDForPN(context.Background(), chat)
		}
	}
	return retryTargets(chat, alt.ToNonAD(), row.IsFromMe, row.Sender, row.SenderJID, ownPN, ownLID)
}

// MediaStatus is the answer of GET /api/media/status.
type MediaStatus struct {
	Total         int64               `json:"total"`
	Stored        int64               `json:"stored"`
	StoredBytes   int64               `json:"stored_bytes"`
	NotTried      int64               `json:"not_tried"`
	NotStored     map[string]int64    `json:"not_stored_by_reason"`
	ByType        map[string][2]int64 `json:"by_type_total_stored"`
	ExpectedBytes int64               `json:"expected_bytes_all"`
	DiskFreeBytes uint64              `json:"disk_free_bytes"`
	SweepRunning  bool                `json:"sweep_running"`
	SweepQueued   int64               `json:"sweep_queued"`
	SweepTotal    int64               `json:"sweep_total"`
	LiveQueue     int                 `json:"live_queue"`
	PhoneQuietTil string              `json:"phone_not_asked_until,omitempty"`
	Connected     bool                `json:"connected"`
}

func (a *mediaArchiver) status() (*MediaStatus, error) {
	s := &MediaStatus{NotStored: map[string]int64{}, ByType: map[string][2]int64{}}
	rows, err := a.store.db.Query(
		`SELECT media_type, COALESCE(archive_state, ''), COALESCE(archive_reason, ''),
			CASE WHEN local_path IS NOT NULL AND local_path <> '' THEN 1 ELSE 0 END, COUNT(*), COALESCE(SUM(file_length), 0)
		FROM messages WHERE media_type IS NOT NULL AND media_type <> '' GROUP BY 1, 2, 3, 4`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var mediaType, state, reason string
		var stored int
		var n, bytes int64
		if err := rows.Scan(&mediaType, &state, &reason, &stored, &n, &bytes); err != nil {
			return nil, err
		}
		s.Total += n
		s.ExpectedBytes += bytes
		t := s.ByType[mediaType]
		t[0] += n
		switch {
		case stored == 1:
			s.Stored += n
			s.StoredBytes += bytes
			t[1] += n
		case state == "":
			s.NotTried += n
		default:
			s.NotStored[reason] += n
		}
		s.ByType[mediaType] = t
	}
	var fs syscall.Statfs_t
	if syscall.Statfs(a.root, &fs) == nil {
		s.DiskFreeBytes = fs.Bavail * uint64(fs.Bsize)
	}
	s.SweepRunning = a.sweeping.Load()
	s.SweepQueued, s.SweepTotal = a.sweepDone.Load(), a.sweepTotal.Load()
	s.LiveQueue = len(a.live)
	if until := a.phoneQuietUntil.Load(); time.Now().Unix() < until {
		s.PhoneQuietTil = time.Unix(until, 0).UTC().Format(time.RFC3339)
	}
	s.Connected = a.connected()
	return s, rows.Err()
}

// registerMediaRoutes adds the archive endpoints to the REST API.
func registerMediaRoutes(a *mediaArchiver) {
	writeJSON := func(w http.ResponseWriter, status int, v interface{}) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(v)
	}

	// POST /api/media/history-probe {"message_id","chat_jid","count"}: ask the phone to
	// send its current copy of an old message again as history; says what changed.
	http.HandleFunc("/api/media/history-probe", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			MessageID string `json:"message_id"`
			ChatJID   string `json:"chat_jid"`
			Count     int    `json:"count"`
		}
		if r.Method != http.MethodPost || json.NewDecoder(r.Body).Decode(&req) != nil || req.MessageID == "" || req.ChatJID == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "POST message_id and chat_jid"})
			return
		}
		if req.Count < 1 || req.Count > 50 {
			req.Count = 5
		}
		out, err := a.historyProbe(r.Context(), req.MessageID, req.ChatJID, req.Count)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, out)
	})

	// GET /api/media/status: how much of the media is stored, and why the rest is not.
	http.HandleFunc("/api/media/status", func(w http.ResponseWriter, r *http.Request) {
		s, err := a.status()
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, s)
	})

	// POST /api/media/backfill {"force":bool,"chat_jid":""}: queue everything not stored.
	// force also retries the files recorded as gone for good.
	http.HandleFunc("/api/media/backfill", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			Force   bool   `json:"force"`
			ChatJID string `json:"chat_jid"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		a.phoneQuietUntil.Store(0)
		n := a.sweep(context.Background(), req.Force, req.ChatJID)
		if n < 0 {
			writeJSON(w, http.StatusConflict, map[string]interface{}{"started": false, "message": "a sweep is already running"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]interface{}{"started": true, "queued": n})
	})

	// GET /api/media/info?message_id=&chat_jid=: the archive record of one message.
	http.HandleFunc("/api/media/info", func(w http.ResponseWriter, r *http.Request) {
		row, err := a.store.loadMediaRow(r.URL.Query().Get("message_id"), r.URL.Query().Get("chat_jid"))
		if err != nil || row.MediaType == "" {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "no media message with that id in that chat"})
			return
		}
		writeJSON(w, http.StatusOK, mediaInfoJSON(row))
	})

	// GET /api/media/file?message_id=&chat_jid=: the file itself, from the stored copy.
	// A file that is not stored yet is fetched first (asking the phone when needed).
	http.HandleFunc("/api/media/file", func(w http.ResponseWriter, r *http.Request) {
		id, chat := r.URL.Query().Get("message_id"), r.URL.Query().Get("chat_jid")
		if id == "" || chat == "" {
			http.Error(w, "message_id and chat_jid are required", http.StatusBadRequest)
			return
		}
		before, err := a.store.loadMediaRow(id, chat)
		if err != nil || before.MediaType == "" {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "no media message with that id in that chat"})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 150*time.Second)
		defer cancel()
		path, err := a.fetch(ctx, id, chat, true)
		if err != nil {
			row, _ := a.store.loadMediaRow(id, chat)
			body := map[string]interface{}{"error": err.Error()}
			if row != nil {
				body["media"] = mediaInfoJSON(row)
			}
			writeJSON(w, http.StatusNotFound, body)
			return
		}
		f, err := os.Open(path)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		defer f.Close()
		st, _ := f.Stat()
		mime := before.MimeType
		if i := strings.Index(mime, ";"); i >= 0 {
			mime = strings.TrimSpace(mime[:i])
		}
		if mime == "" {
			head := make([]byte, 512)
			n, _ := f.Read(head)
			mime = http.DetectContentType(head[:n])
			_, _ = f.Seek(0, 0)
		}
		source := "stored copy"
		if before.LocalPath == "" {
			source = "fetched now"
		}
		w.Header().Set("Content-Type", mime)
		w.Header().Set("X-Media-Type", before.MediaType)
		w.Header().Set("X-Media-Filename", filepath.Base(before.Filename))
		w.Header().Set("X-Media-Source", source)
		http.ServeContent(w, r, "", st.ModTime(), f)
	})
}

func mediaInfoJSON(row *mediaRow) map[string]interface{} {
	state := row.State
	if row.LocalPath != "" {
		state = archStored
	} else if state == "" {
		state = "not_tried"
	}
	return map[string]interface{}{
		"message_id":  row.ID,
		"chat_jid":    row.ChatJID,
		"media_type":  row.MediaType,
		"filename":    filepath.Base(row.Filename),
		"mime_type":   row.MimeType,
		"file_length": row.FileLength,
		"state":       state,
		"reason":      row.Reason,
		"detail":      row.Err,
		"attempts":    row.Attempts,
	}
}

// adoptExisting links files that are already on disk (fetched on demand before the
// archive existed) to their messages, without asking WhatsApp or the phone for anything.
func (a *mediaArchiver) adoptExisting() int {
	rows, err := a.store.db.Query(`SELECT id, chat_jid, media_type, COALESCE(filename, ''), file_sha256 FROM messages
		WHERE media_type IS NOT NULL AND media_type <> '' AND (local_path IS NULL OR local_path = '')`)
	if err != nil {
		return 0
	}
	type found struct{ id, chat, rel string }
	var hits []found
	for rows.Next() {
		var id, chat, mediaType, filename string
		var sum []byte
		if rows.Scan(&id, &chat, &mediaType, &filename, &sum) != nil {
			continue
		}
		rel := filepath.Join(chatDirName(chat), archiveFileName(mediaType, filename, id))
		if st, err := os.Stat(filepath.Join(a.root, rel)); err == nil && st.Size() > 0 && !st.IsDir() {
			// A document (its name was chosen by the sender) is linked only when it is
			// proven to be the message's file.
			if mediaType == "document" && !fileHasSHA256(filepath.Join(a.root, rel), sum) {
				continue
			}
			hits = append(hits, found{id, chat, rel})
		}
	}
	rows.Close()
	for _, h := range hits {
		_ = a.store.markStored(h.id, h.chat, h.rel, "")
	}
	return len(hits)
}

// fileHasSHA256 says whether the file on disk has the given checksum, reading it in pieces.
func fileHasSHA256(path string, want []byte) bool {
	if len(want) != sha256.Size {
		return false
	}
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return false
	}
	return bytes.Equal(h.Sum(nil), want)
}
