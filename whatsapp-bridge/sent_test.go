package main

import (
	"path/filepath"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

func TestRecordSentMessage(t *testing.T) {
	store, err := newMessageStoreAt(filepath.Join(t.TempDir(), "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	chat := types.JID{User: "31600000000", Server: types.DefaultUserServer}
	if err := store.StoreChat(chat.String(), "Known Name", time.Unix(100, 0)); err != nil {
		t.Fatal(err)
	}

	ts := time.Unix(200, 0)
	msg := &waE2E.Message{Conversation: proto.String("hoi")}
	if err := recordSentMessage(store, "31611111111", chat, msg, "ABC123", ts); err != nil {
		t.Fatal(err)
	}

	var content, sender, name string
	var fromMe bool
	if err := store.db.QueryRow("SELECT content, sender, is_from_me FROM messages WHERE id = ? AND chat_jid = ?", "ABC123", chat.String()).Scan(&content, &sender, &fromMe); err != nil {
		t.Fatalf("sent message not stored: %v", err)
	}
	if content != "hoi" || sender != "31611111111" || !fromMe {
		t.Errorf("got content=%q sender=%q fromMe=%v", content, sender, fromMe)
	}
	if err := store.db.QueryRow("SELECT name FROM chats WHERE jid = ?", chat.String()).Scan(&name); err != nil || name != "Known Name" {
		t.Errorf("chat name should be kept, got %q (%v)", name, err)
	}

	// A chat that is not known yet gets its number as name.
	other := types.JID{User: "31622222222", Server: types.DefaultUserServer}
	if err := recordSentMessage(store, "31611111111", other, msg, "DEF456", ts); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRow("SELECT name FROM chats WHERE jid = ?", other.String()).Scan(&name); err != nil || name != "31622222222" {
		t.Errorf("new chat name: got %q (%v)", name, err)
	}
}
