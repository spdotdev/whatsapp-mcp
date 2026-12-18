package main

import (
	"path/filepath"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

func reactionMsg(targetID, emoji string) *waE2E.Message {
	return &waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{
		Key:  &waCommon.MessageKey{ID: proto.String(targetID)},
		Text: proto.String(emoji),
	}}
}

func TestRecordReaction(t *testing.T) {
	store, err := newMessageStoreAt(filepath.Join(t.TempDir(), "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	chat := types.JID{User: "120363000000000000", Server: types.GroupServer}
	if err := store.StoreChat(chat.String(), "Group", time.Unix(100, 0)); err != nil {
		t.Fatal(err)
	}
	if err := store.StoreMessage("MSG1", chat.String(), "31611111111", "the answer", time.Unix(100, 0), true, "", "", "", nil, nil, nil, 0); err != nil {
		t.Fatal(err)
	}

	// A normal message is not a reaction.
	if ok, err := recordReaction(store, chat, "31622222222", false, time.Unix(150, 0), &waE2E.Message{Conversation: proto.String("hoi")}); ok || err != nil {
		t.Fatalf("plain text: got ok=%v err=%v", ok, err)
	}

	// Two people react, one of them changes the reaction afterwards.
	for _, r := range []struct {
		sender, emoji string
		at            int64
	}{
		{"31622222222", "❤️", 200},
		{"31633333333", "😂", 210},
		{"31622222222", "👍", 220},
	} {
		ok, err := recordReaction(store, chat, r.sender, false, time.Unix(r.at, 0), reactionMsg("MSG1", r.emoji))
		if !ok || err != nil {
			t.Fatalf("reaction by %s: ok=%v err=%v", r.sender, ok, err)
		}
	}

	msgs, err := store.ListMessages(ListMessagesParams{ChatJID: chat.String(), Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 1 {
		t.Fatalf("a reaction must not become a message, got %d messages", len(msgs))
	}
	got := msgs[0].Reactions
	if len(got) != 2 {
		t.Fatalf("want 2 reactions, got %+v", got)
	}
	if got[0].Sender != "31633333333" || got[0].Emoji != "😂" {
		t.Errorf("first reaction: %+v", got[0])
	}
	if got[1].Sender != "31622222222" || got[1].Emoji != "👍" || got[1].Timestamp != timeStr(time.Unix(220, 0)) || got[1].IsFromMe {
		t.Errorf("changed reaction: %+v", got[1])
	}

	// The context read returns them too.
	ctx, err := store.GetMessageContext("MSG1", 1, 1)
	if err != nil || ctx == nil || len(ctx.Message.Reactions) != 2 {
		t.Errorf("context should carry the reactions, got %+v (%v)", ctx, err)
	}

	// An empty reaction text removes the reaction.
	if _, err := recordReaction(store, chat, "31622222222", false, time.Unix(230, 0), reactionMsg("MSG1", "")); err != nil {
		t.Fatal(err)
	}
	left, err := store.GetReactions("MSG1", chat.String())
	if err != nil || len(left) != 1 || left[0].Sender != "31633333333" {
		t.Errorf("after removal: %+v (%v)", left, err)
	}
}

func TestRecordHistoryReactions(t *testing.T) {
	store, err := newMessageStoreAt(filepath.Join(t.TempDir(), "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	msg := &waWeb.WebMessageInfo{
		Key: &waCommon.MessageKey{ID: proto.String("MSG9")},
		Reactions: []*waWeb.Reaction{
			{
				Key:               &waCommon.MessageKey{FromMe: proto.Bool(false), Participant: proto.String("31644444444@s.whatsapp.net")},
				Text:              proto.String("👍"),
				SenderTimestampMS: proto.Int64(300000),
			},
			{
				Key:               &waCommon.MessageKey{FromMe: proto.Bool(true)},
				Text:              proto.String("🙏"),
				SenderTimestampMS: proto.Int64(310000),
			},
		},
	}
	if err := recordHistoryReactions(store, "120363000000000000@g.us", "120363000000000000", "31611111111", msg); err != nil {
		t.Fatal(err)
	}
	got, err := store.GetReactions("MSG9", "120363000000000000@g.us")
	if err != nil || len(got) != 2 {
		t.Fatalf("got %+v (%v)", got, err)
	}
	if got[0].Sender != "31644444444" || got[0].Emoji != "👍" || got[0].IsFromMe {
		t.Errorf("group member reaction: %+v", got[0])
	}
	if got[1].Sender != "31611111111" || !got[1].IsFromMe {
		t.Errorf("own reaction: %+v", got[1])
	}
}
