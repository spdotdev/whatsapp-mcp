package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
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
	case <-time.After(a.retryTimeout):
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
	for _, target := range a.targets(row) {
		evt, err = a.requestCopy(ctx, row, target)
		if err == nil || !errors.Is(err, errPhoneNoAnswer) {
			break
		}
	}
	record := func(answer string) string {
		_, _ = a.store.db.Exec("UPDATE messages SET resend_answer = ? WHERE id = ? AND chat_jid = ?", answer, row.ID, row.ChatJID)
		row.ResendAnswer = answer
		return "phone's own copy: " + answer
	}
	if err != nil {
		if errors.Is(err, errPhoneNoAnswer) {
			return nil, "phone's own copy: no answer" // not recorded, so it is asked again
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
