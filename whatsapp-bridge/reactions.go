package main

import (
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
)

// Reactions (a thumbs up on a message and the like) arrive as their own
// message that points at the message they react to. They are kept in their
// own table, one row per (message, person): a new reaction by the same person
// replaces the old one, and an empty reaction text means "reaction removed".

const reactionsSchema = `
	CREATE TABLE IF NOT EXISTS reactions (
		message_id TEXT,
		chat_jid TEXT,
		sender TEXT,
		emoji TEXT,
		timestamp TIMESTAMP,
		is_from_me BOOLEAN,
		PRIMARY KEY (message_id, chat_jid, sender)
	);
`

// ReactionJSON is one reaction on a message, as returned by the read API.
type ReactionJSON struct {
	Sender    string `json:"sender"`
	Emoji     string `json:"emoji"`
	Timestamp string `json:"timestamp"`
	IsFromMe  bool   `json:"is_from_me"`
}

// StoreReaction saves a reaction, or removes it when emoji is empty.
func (store *MessageStore) StoreReaction(messageID, chatJID, sender, emoji string, timestamp time.Time, isFromMe bool) error {
	if messageID == "" || chatJID == "" {
		return nil
	}
	if emoji == "" {
		_, err := store.db.Exec(
			"DELETE FROM reactions WHERE message_id = ? AND chat_jid = ? AND sender = ?",
			messageID, chatJID, sender,
		)
		return err
	}
	_, err := store.db.Exec(
		`INSERT OR REPLACE INTO reactions (message_id, chat_jid, sender, emoji, timestamp, is_from_me)
		VALUES (?, ?, ?, ?, ?, ?)`,
		messageID, chatJID, sender, emoji, timestamp, isFromMe,
	)
	return err
}

// GetReactions returns the reactions on one message, oldest first.
func (store *MessageStore) GetReactions(messageID, chatJID string) ([]ReactionJSON, error) {
	id, twin := store.bothIDs(chatJID)
	rows, err := store.db.Query(
		"SELECT sender, emoji, timestamp, is_from_me FROM reactions WHERE message_id = ? AND chat_jid IN (?, ?) ORDER BY timestamp ASC",
		messageID, id, twin,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []ReactionJSON
	for rows.Next() {
		var r ReactionJSON
		var ts time.Time
		if err := rows.Scan(&r.Sender, &r.Emoji, &ts, &r.IsFromMe); err != nil {
			return nil, err
		}
		r.Timestamp = timeStr(ts)
		result = append(result, r)
	}
	return result, rows.Err()
}

// attachReactions fills in the Reactions field of each message.
func (store *MessageStore) attachReactions(msgs []MessageJSON) error {
	for i := range msgs {
		reactions, err := store.GetReactions(msgs[i].ID, msgs[i].ChatJID)
		if err != nil {
			return err
		}
		msgs[i].Reactions = reactions
	}
	return nil
}

// recordReaction stores a live reaction event. It reports whether msg was a
// reaction, so the caller can stop treating it as a normal message.
func recordReaction(store *MessageStore, chat types.JID, sender string, isFromMe bool, ts time.Time, msg *waE2E.Message) (bool, error) {
	reaction := msg.GetReactionMessage()
	if reaction == nil {
		return false, nil
	}
	return true, store.StoreReaction(reaction.GetKey().GetID(), chat.String(), sender, reaction.GetText(), ts, isFromMe)
}

// recordHistoryReactions stores the reactions that a history sync carries on
// a message. ownUser is the bridge account's own number, chatUser the other
// side of a direct chat.
func recordHistoryReactions(store *MessageStore, chatJID, chatUser, ownUser string, msg *waWeb.WebMessageInfo) error {
	messageID := msg.GetKey().GetID()
	for _, reaction := range msg.GetReactions() {
		key := reaction.GetKey()
		isFromMe := key.GetFromMe()
		sender := chatUser
		if isFromMe {
			sender = ownUser
		} else if participant := key.GetParticipant(); participant != "" {
			sender = participant
			if jid, err := types.ParseJID(participant); err == nil {
				sender = jid.User
			}
		}
		ts := time.UnixMilli(reaction.GetSenderTimestampMS())
		if err := store.StoreReaction(messageID, chatJID, sender, reaction.GetText(), ts, isFromMe); err != nil {
			return err
		}
	}
	return nil
}
