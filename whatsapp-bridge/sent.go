package main

import (
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
)

// recordSentMessage saves a message the bridge itself just sent. WhatsApp does not echo
// those back as an event, so without this the message has an id but never shows up in
// list_messages (and cannot be revoked later). The chat keeps its existing name.
func recordSentMessage(store *MessageStore, ownUser string, chat types.JID, msg *waE2E.Message, id string, ts time.Time) error {
	if store == nil {
		return nil
	}
	chatJID := chat.String()

	name := chat.User
	var existing string
	if err := store.db.QueryRow("SELECT name FROM chats WHERE jid = ?", chatJID).Scan(&existing); err == nil && existing != "" {
		name = existing
	}
	if err := store.StoreChat(chatJID, name, ts); err != nil {
		return err
	}

	content := extractTextContent(msg)
	mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength := extractMediaInfo(msg, id)
	if err := store.StoreMessage(id, chatJID, ownUser, content, ts, true,
		mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength); err != nil {
		return err
	}
	if mediaType != "" {
		directPath, mimeType := extractMediaExtras(msg)
		if err := store.SetMediaExtras(id, chatJID, "", directPath, mimeType); err != nil {
			return err
		}
		archiver.enqueue(id, chatJID)
	}
	return nil
}
