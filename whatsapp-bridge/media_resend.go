package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

// A second way to get an old file back: ask the phone for its own current copy of the
// message. A re-upload answer carries only a new link; when the phone encrypted that
// upload with another key than the one this device has, the phone's copy of the message
// is the only place that key can be read from.

// resendChans routes the phone's copy of a message back to the fetch that asked for it.
var resendChans sync.Map // message id -> chan *events.Message

// routeResentCopy hands a message event that answers such a request to its waiter. It
// reports whether the event was one (those are never stored as new messages).
func routeResentCopy(evt *events.Message) bool {
	if evt.UnavailableRequestID == "" {
		return false
	}
	if ch, ok := resendChans.Load(evt.Info.ID); ok {
		select {
		case ch.(chan *events.Message) <- evt:
		default:
		}
	}
	return true
}

// askPhoneForCopy sends the request to the user's own phone (a message between the
// user's own devices, nobody else receives anything) and waits for the copy.
func (a *mediaArchiver) askPhoneForCopy(ctx context.Context, row *mediaRow, target retryTarget) (*events.Message, error) {
	ch := make(chan *events.Message, 1)
	resendChans.Store(row.ID, ch)
	defer resendChans.Delete(row.ID)

	sender := target.Sender
	if !row.IsFromMe && sender.IsEmpty() {
		sender = target.Chat
	}
	if row.IsFromMe {
		sender = types.EmptyJID
	}
	req := a.client.BuildUnavailableMessageRequest(target.Chat, sender, row.ID)
	if _, err := a.client.SendPeerMessage(ctx, req); err != nil {
		return nil, fmt.Errorf("send request: %w", err)
	}
	select {
	case evt := <-ch:
		return evt, nil
	case <-time.After(10 * time.Second): // the phone answers within a second or two, or not at all
		return nil, errPhoneNoAnswer
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func sameOrNot(same bool) string {
	if same {
		return "same"
	}
	return "different"
}

// tryPhoneCopy asks the phone for its copy of the message, records how it differs from
// what is stored, and when the key or the link differ tries to fetch the file with the
// copy's values. It returns the file, or nil and one sentence for the error detail.
func (a *mediaArchiver) tryPhoneCopy(ctx context.Context, row *mediaRow, mt whatsmeow.MediaType) ([]byte, string) {
	if a.requestCopy == nil {
		return nil, ""
	}
	if row.ResendAnswer != "" {
		return nil, "phone's own copy (asked before): " + row.ResendAnswer
	}
	var evt *events.Message
	var err error
	if targets := a.targets(row); len(targets) > 0 {
		evt, err = a.requestCopy(ctx, row, targets[0])
	}
	record := func(answer string) string {
		_, _ = a.store.db.Exec("UPDATE messages SET resend_answer = ? WHERE id = ? AND chat_jid = ?", answer, row.ID, row.ChatJID)
		row.ResendAnswer = answer
		return "phone's own copy: " + answer
	}
	if err != nil {
		if errors.Is(err, errPhoneNoAnswer) {
			return nil, record("the phone sent no copy (no answer, or an answer without the message)")
		}
		return nil, "phone's own copy: " + err.Error()
	}
	if evt == nil {
		return nil, "phone's own copy: no way to name the message"
	}
	mediaType, _, _, key, sha, enc, length := extractMediaInfo(evt.Message, row.ID)
	path, _ := extractMediaExtras(evt.Message)
	if mediaType == "" || len(key) == 0 {
		return nil, record("the copy holds no file key")
	}
	answer := fmt.Sprintf("key %s, file checksum %s, link %s", sameOrNot(bytes.Equal(key, row.MediaKey)),
		sameOrNot(bytes.Equal(sha, row.SHA256)), sameOrNot(path == row.DirectPath))
	if bytes.Equal(key, row.MediaKey) && (path == "" || path == row.DirectPath) {
		return nil, record(answer + "; nothing new to try")
	}

	copyRow := *row
	copyRow.MediaKey, copyRow.SHA256, copyRow.EncSHA256, copyRow.FileLength = key, sha, enc, length
	var notes []string
	for _, p := range []string{path, row.DirectPath} {
		if !strings.HasPrefix(p, "/") {
			continue
		}
		var data []byte
		var derr error
		if len(enc) == 32 {
			data, derr = a.download(ctx, p, &copyRow, mt)
		} else {
			derr = whatsmeow.ErrInvalidMediaEncSHA256
		}
		if derr != nil {
			data, derr = a.downloadReuploaded(ctx, p, &copyRow, mt)
		}
		if derr == nil && len(data) > 0 {
			_, _ = a.store.db.Exec(
				`UPDATE messages SET media_key = ?, file_sha256 = ?, file_enc_sha256 = ?, file_length = ?, direct_path = ? WHERE id = ? AND chat_jid = ?`,
				key, sha, enc, length, p, row.ID, row.ChatJID)
			record(answer + "; file fetched with the copy's values")
			return data, ""
		}
		notes = append(notes, fmt.Sprintf("%v", derr))
		if path == row.DirectPath {
			break
		}
	}
	return nil, record(answer+"; fetch with the copy's values failed") + ": " + strings.Join(notes, " | ")
}

// onDemandHistory* count the older history the phone sent because it was asked to.
var onDemandHistoryEvents, onDemandHistoryMessages atomic.Int64

// historyProbe asks the phone to send again, as history, the messages just before the
// message that follows the given one in its chat (so the given one is among them). The
// phone's current copy then comes in through the normal history path; when its file key
// differs from the stored one, the old key is kept in media_key_history and the new one
// is used from then on. It reports what changed, never a key.
func (a *mediaArchiver) historyProbe(ctx context.Context, id, chatJID string, count int) (map[string]interface{}, error) {
	row, err := a.store.loadMediaRow(id, chatJID)
	if err != nil {
		return nil, fmt.Errorf("message not found: %v", err)
	}
	var anchorID string
	var anchorTime time.Time
	var anchorFromMe bool
	err = a.store.db.QueryRow(
		`SELECT id, timestamp, is_from_me FROM messages WHERE chat_jid = ? AND timestamp >= (SELECT timestamp FROM messages WHERE id = ? AND chat_jid = ?)
			AND id <> ? ORDER BY timestamp ASC LIMIT 1`, chatJID, id, chatJID, id).Scan(&anchorID, &anchorTime, &anchorFromMe)
	if err != nil {
		return nil, fmt.Errorf("no later message in this chat to ask from: %v", err)
	}
	chat, err := types.ParseJID(chatJID)
	if err != nil {
		return nil, err
	}
	eventsBefore, messagesBefore := onDemandHistoryEvents.Load(), onDemandHistoryMessages.Load()
	info := &types.MessageInfo{ID: anchorID, Timestamp: anchorTime, MessageSource: types.MessageSource{Chat: chat, IsFromMe: anchorFromMe}}
	if _, err := a.client.SendPeerMessage(ctx, a.client.BuildHistorySyncRequest(info, count)); err != nil {
		return nil, fmt.Errorf("send request: %w", err)
	}
	deadline := time.Now().Add(40 * time.Second)
	for time.Now().Before(deadline) && onDemandHistoryEvents.Load() == eventsBefore {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	time.Sleep(2 * time.Second) // let the history be stored
	after, err := a.store.loadMediaRow(id, chatJID)
	if err != nil {
		return nil, err
	}
	var kept int
	_ = a.store.db.QueryRow("SELECT COUNT(*) FROM media_key_history WHERE id = ? AND chat_jid = ?", id, chatJID).Scan(&kept)
	return map[string]interface{}{
		"asked_from_message":        anchorID,
		"history_answers":           onDemandHistoryEvents.Load() - eventsBefore,
		"history_messages_received": onDemandHistoryMessages.Load() - messagesBefore,
		"key_changed":               !bytes.Equal(row.MediaKey, after.MediaKey),
		"file_checksum_changed":     !bytes.Equal(row.SHA256, after.SHA256),
		"link_changed":              row.DirectPath != after.DirectPath,
		"old_keys_kept":             kept,
	}, nil
}
