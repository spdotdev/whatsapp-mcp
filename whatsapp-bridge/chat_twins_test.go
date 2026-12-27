package main

import (
	"path/filepath"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/types"
)

const (
	selfPN  = "31600000001@s.whatsapp.net"
	selfLID = "900000000000001@lid"
	otherPN = "31600000002@s.whatsapp.net"
)

// The chat with yourself as it really was on 27 Dec 2026: what the bridge sent under the
// phone number, what was typed on the phone under the second id.
func twinStore(t *testing.T, linked bool) *MessageStore {
	t.Helper()
	store, err := newMessageStoreAt(filepath.Join(t.TempDir(), "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	add := func(id, chat, name, sender, text string, sec int64, fromMe bool) {
		t.Helper()
		if err := store.StoreChat(chat, name, time.Unix(sec, 0)); err != nil {
			t.Fatal(err)
		}
		if err := store.StoreMessage(id, chat, sender, text, time.Unix(sec, 0), fromMe, "", "", "", nil, nil, nil, 0); err != nil {
			t.Fatal(err)
		}
	}
	add("SENT1", selfPN, "Me", "31600000001", "alert", 100, true)
	add("TYPED1", selfLID, "900000000000001", "900000000000001", "Hi", 200, true)
	add("SENT2", selfPN, "Me", "31600000001", "second alert", 300, true)
	add("TYPED2", selfLID, "900000000000001", "900000000000001", "last", 400, true)
	add("OTHER", otherPN, "Someone", "31600000002", "hello", 250, false)
	add("GROUP", "1@g.us", "Group", "900000000000001", "in a group", 260, true)
	if linked {
		if err := store.LinkChats(types.NewJID("900000000000001", types.HiddenUserServer), types.NewJID("31600000001", types.DefaultUserServer)); err != nil {
			t.Fatal(err)
		}
	}
	return store
}

func ids(msgs []MessageJSON) string {
	out := ""
	for _, m := range msgs {
		out += m.ID + " "
	}
	return out
}

func TestBothIDsOfAChatReadAsOneConversation(t *testing.T) {
	store := twinStore(t, true)
	for _, chat := range []string{selfPN, selfLID} {
		msgs, err := store.ListMessages(ListMessagesParams{ChatJID: chat, Limit: 20})
		if err != nil {
			t.Fatal(err)
		}
		if got := ids(msgs); got != "TYPED2 SENT2 TYPED1 SENT1 " {
			t.Errorf("%s: %s", chat, got)
		}
		if msgs[0].ChatJID != selfLID || msgs[1].ChatJID != selfPN {
			t.Error("a message must keep the id it is stored under: deleting and files need it")
		}
		c, err := store.GetChat(chat, true)
		if err != nil || c == nil {
			t.Fatal(c, err)
		}
		if c.JID != chat || *c.Name != "Me" || *c.LastMessage != "last" {
			t.Errorf("%s: %+v", chat, c)
		}
		last, err := store.GetLastInteraction(chat)
		if err != nil || last == nil || last.ID != "TYPED2" {
			t.Errorf("%s: last interaction %+v %v", chat, last, err)
		}
	}
	msgs, _ := store.ListMessages(ListMessagesParams{ChatJID: otherPN, Limit: 20})
	if ids(msgs) != "OTHER " {
		t.Errorf("another chat changed: %s", ids(msgs))
	}
	msgs, _ = store.ListMessages(ListMessagesParams{SenderPhoneNumber: "31600000001", Limit: 20})
	if ids(msgs) != "TYPED2 SENT2 GROUP TYPED1 SENT1 " {
		t.Errorf("by sender: %s", ids(msgs))
	}
	msgs, _ = store.ListMessages(ListMessagesParams{ChatJID: selfPN, Limit: 2, Page: 1})
	if ids(msgs) != "TYPED1 SENT1 " {
		t.Errorf("second page: %s", ids(msgs))
	}
	ctx, err := store.GetMessageContext("SENT2", 5, 5)
	if err != nil || ids(ctx.Before) != "TYPED1 SENT1 " || ids(ctx.After) != "TYPED2 " {
		t.Errorf("context: %+v %v", ctx, err)
	}
}

func TestAChatWithTwoIDsIsListedOnce(t *testing.T) {
	store := twinStore(t, true)
	chats, err := store.ListChats("", 20, 0, true, "last_active")
	if err != nil {
		t.Fatal(err)
	}
	if len(chats) != 3 || chats[0].JID != selfLID || *chats[0].Name != "Me" || *chats[0].LastMessage != "last" {
		t.Fatalf("%+v", chats)
	}
	// Found by the name that only the other id carries, and by the phone number.
	for _, q := range []string{"me", "31600000001"} {
		found, err := store.ListChats(q, 20, 0, false, "name")
		if err != nil {
			t.Fatal(err)
		}
		ok := false
		for _, c := range found {
			ok = ok || c.JID == selfLID
		}
		if !ok {
			t.Errorf("%q: %+v", q, found)
		}
	}
	c, err := store.GetDirectChatByContact("31600000001")
	if err != nil || c == nil || *c.LastMessage != "last" {
		t.Errorf("%+v %v", c, err)
	}
	// Two chats that were last used in the same second still give one line.
	if err := store.StoreChat(selfPN, "Me", time.Unix(400, 0)); err != nil {
		t.Fatal(err)
	}
	if chats, _ = store.ListChats("", 20, 0, false, "last_active"); len(chats) != 3 {
		t.Errorf("same second: %+v", chats)
	}
}

func TestAMessageStoredUnderBothIDsIsShownOnce(t *testing.T) {
	store := twinStore(t, true)
	if err := store.StoreMessage("SENT1", selfLID, "900000000000001", "alert", time.Unix(100, 0), true, "", "", "", nil, nil, nil, 0); err != nil {
		t.Fatal(err)
	}
	msgs, err := store.ListMessages(ListMessagesParams{ChatJID: selfPN, Limit: 20})
	if err != nil || ids(msgs) != "TYPED2 SENT2 TYPED1 SENT1 " || msgs[3].ChatJID != selfLID {
		t.Fatalf("%s %v", ids(msgs), err)
	}
}

func TestAReactionUnderTheOtherIDIsFound(t *testing.T) {
	store := twinStore(t, true)
	if err := store.StoreReaction("SENT2", selfLID, "900000000000001", "👍", time.Unix(301, 0), true); err != nil {
		t.Fatal(err)
	}
	r, err := store.GetReactions("SENT2", selfPN)
	if err != nil || len(r) != 1 {
		t.Fatalf("%+v %v", r, err)
	}
}

func TestChatsAreNotJoinedWithoutAPair(t *testing.T) {
	store := twinStore(t, false)
	msgs, _ := store.ListMessages(ListMessagesParams{ChatJID: selfPN, Limit: 20})
	if ids(msgs) != "SENT2 SENT1 " {
		t.Errorf("%s", ids(msgs))
	}
	if chats, _ := store.ListChats("", 20, 0, true, "name"); len(chats) != 4 {
		t.Errorf("%+v", chats)
	}
}

func TestAPersonKeepsOnePair(t *testing.T) {
	store := twinStore(t, true)
	pn := types.NewJID("31600000001", types.DefaultUserServer)
	if err := store.LinkChats(types.NewJID("77", types.HiddenUserServer), pn); err != nil {
		t.Fatal(err)
	}
	if store.twinOf(selfPN) != "77@lid" || store.twinOf("77@lid") != selfPN || store.twinOf(selfLID) != "" {
		t.Error("the old pair must be gone")
	}
	// Not a pair: nothing known yet, or a group.
	for _, bad := range []types.JID{{}, types.NewJID("1", types.GroupServer)} {
		if err := store.LinkChats(bad, pn); err != nil || store.twinOf(selfPN) != "77@lid" {
			t.Errorf("%v changed the pair", bad)
		}
	}
}

func TestTwoMessagesInTheLastSecondGiveOneLine(t *testing.T) {
	store := twinStore(t, true)
	if err := store.StoreMessage("OTHER2", otherPN, "31600000002", "again", time.Unix(250, 0), false, "", "", "", nil, nil, nil, 0); err != nil {
		t.Fatal(err)
	}
	for _, sort := range []string{"last_active", "name"} {
		chats, err := store.ListChats("", 20, 0, true, sort)
		if err != nil || len(chats) != 3 {
			t.Errorf("%s: %+v %v", sort, chats, err)
		}
	}
}
