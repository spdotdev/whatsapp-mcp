package main

import (
	"context"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// One private chat, two ids.
//
// WhatsApp names a person by phone number (<number>@s.whatsapp.net) or by a second id
// (<number>@lid). What the phone sends arrives under the second id, what this bridge
// sends to a phone number is stored under the first, so one conversation ends up as two
// chats. The rows stay as they came in, because the id matters to WhatsApp (a message in
// the chat with yourself can only be deleted under its @lid id) and to the stored files.
// Instead the reads treat both ids as one chat, with the pairs kept in chat_twins.

const chatTwinsSchema = `
	CREATE TABLE IF NOT EXISTS chat_twins (
		jid TEXT PRIMARY KEY,
		twin TEXT NOT NULL
	);
`

// hideTwinCopy leaves out the phone number copy of a message that is also stored under the
// @lid id (history sync can bring back a message the bridge already stored when sending it).
const hideTwinCopy = `NOT (messages.chat_jid LIKE '%@s.whatsapp.net' AND EXISTS (
	SELECT 1 FROM chat_twins JOIN messages AS copy ON copy.chat_jid = chat_twins.twin AND copy.id = messages.id
	WHERE chat_twins.jid = messages.chat_jid))`

// LinkChats records that lid and pn are the same person. A person keeps one pair: an older
// pair that holds either id is replaced.
func (store *MessageStore) LinkChats(lid, pn types.JID) error {
	if lid.Server != types.HiddenUserServer || pn.Server != types.DefaultUserServer || lid.User == "" || pn.User == "" {
		return nil
	}
	l, p := lid.ToNonAD().String(), pn.ToNonAD().String()
	if store.twinOf(l) == p && store.twinOf(p) == l {
		return nil
	}
	tx, err := store.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`DELETE FROM chat_twins WHERE jid IN (?, ?) OR twin IN (?, ?)`, l, p, l, p); err != nil {
		return err
	}
	if _, err := tx.Exec(`INSERT INTO chat_twins (jid, twin) VALUES (?, ?), (?, ?)`, l, p, p, l); err != nil {
		return err
	}
	return tx.Commit()
}

// twinOf returns the other id of the same private chat, empty when none is known.
func (store *MessageStore) twinOf(jid string) string {
	var twin string
	_ = store.db.QueryRow(`SELECT twin FROM chat_twins WHERE jid = ?`, jid).Scan(&twin)
	return twin
}

// bothIDs returns the given chat id and its twin. Without a twin it is the same id twice,
// so a query can always use "IN (?, ?)".
func (store *MessageStore) bothIDs(jid string) (string, string) {
	if twin := store.twinOf(jid); twin != "" {
		return jid, twin
	}
	return jid, jid
}

// bothUsers does the same for a bare sender number, the way messages.sender stores it.
func (store *MessageStore) bothUsers(user string) (string, string) {
	if strings.Contains(user, "@") {
		return user, user
	}
	for _, server := range []string{types.DefaultUserServer, types.HiddenUserServer} {
		if twin := store.twinOf(user + "@" + server); twin != "" {
			return user, strings.SplitN(twin, "@", 2)[0]
		}
	}
	return user, user
}

// linkChat asks WhatsApp's own list on this server for the other id of a private chat.
// It makes no request to WhatsApp.
func linkChat(ctx context.Context, client *whatsmeow.Client, store *MessageStore, chat types.JID) error {
	chat = chat.ToNonAD()
	if id := client.Store.ID; id != nil {
		own, ownLID := id.ToNonAD(), client.Store.GetLID().ToNonAD()
		if chat == own || chat == ownLID {
			return store.LinkChats(ownLID, own)
		}
	}
	if client.Store.LIDs == nil {
		return nil
	}
	switch chat.Server {
	case types.HiddenUserServer:
		pn, err := client.Store.LIDs.GetPNForLID(ctx, chat)
		if err != nil {
			return err
		}
		return store.LinkChats(chat, pn)
	case types.DefaultUserServer:
		lid, err := client.Store.LIDs.GetLIDForPN(ctx, chat)
		if err != nil {
			return err
		}
		return store.LinkChats(lid, chat)
	}
	return nil
}

// linkAllChats pairs every stored private chat.
func linkAllChats(ctx context.Context, client *whatsmeow.Client, store *MessageStore) error {
	rows, err := store.db.Query(`SELECT jid FROM chats WHERE jid LIKE '%@lid' OR jid LIKE '%@s.whatsapp.net'`)
	if err != nil {
		return err
	}
	var chats []types.JID
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			rows.Close()
			return err
		}
		if jid, err := types.ParseJID(s); err == nil {
			chats = append(chats, jid)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, chat := range chats {
		if err := linkChat(ctx, client, store, chat); err != nil {
			return err
		}
	}
	return nil
}

// keepChatsLinked pairs the stored chats at the start and then every few minutes, because
// WhatsApp can tell the second id of a person later than the first message.
func keepChatsLinked(ctx context.Context, client *whatsmeow.Client, store *MessageStore, every time.Duration, logger waLog.Logger) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		if err := linkAllChats(ctx, client, store); err != nil {
			logger.Warnf("Failed to pair the two ids of private chats: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
