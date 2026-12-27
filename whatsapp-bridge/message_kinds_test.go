package main

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// Every kind of message another person can send goes through the real handler, in a private
// chat and in a group, and has to be readable afterwards.
func TestMessagesFromOtherPeopleAreStored(t *testing.T) {
	kinds := map[string]struct {
		msg  *waProto.Message
		want string
	}{
		"plain text":       {&waProto.Message{Conversation: proto.String("hello")}, "hello"},
		"text with a link": {&waProto.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String("see https://a.nl")}}, "see https://a.nl"},
		"disappearing text": {&waProto.Message{EphemeralMessage: &waE2E.FutureProofMessage{Message: &waProto.Message{Conversation: proto.String("gone tomorrow")}}},
			"gone tomorrow"},
		"location": {&waProto.Message{LocationMessage: &waE2E.LocationMessage{DegreesLatitude: proto.Float64(51.44), DegreesLongitude: proto.Float64(5.47), Name: proto.String("Station")}},
			"[location] Station 51.44,5.47"},
		"live location": {&waProto.Message{LiveLocationMessage: &waE2E.LiveLocationMessage{DegreesLatitude: proto.Float64(51.44), DegreesLongitude: proto.Float64(5.47)}},
			"[live location] 51.44,5.47"},
		"contact": {&waProto.Message{ContactMessage: &waE2E.ContactMessage{DisplayName: proto.String("Jan"), Vcard: proto.String("BEGIN:VCARD\nTEL;waid=31600000009:+31 6 00000009\nEND:VCARD")}},
			"[contact] Jan +31 6 00000009"},
		"contacts": {&waProto.Message{ContactsArrayMessage: &waE2E.ContactsArrayMessage{Contacts: []*waE2E.ContactMessage{{DisplayName: proto.String("Jan")}, {DisplayName: proto.String("Piet")}}}},
			"[contact] Jan\n[contact] Piet"},
		"poll": {&waProto.Message{PollCreationMessageV3: &waE2E.PollCreationMessage{Name: proto.String("When?"), Options: []*waE2E.PollCreationMessage_Option{{OptionName: proto.String("Sat")}, {OptionName: proto.String("Sun")}}}},
			"[poll] When?\n- Sat\n- Sun"},
		"event":         {&waProto.Message{EventMessage: &waE2E.EventMessage{Name: proto.String("Dinner"), StartTime: proto.Int64(1798394400)}}, "[event] Dinner 2026-12-27 18:00 UTC"},
		"group invite":  {&waProto.Message{GroupInviteMessage: &waE2E.GroupInviteMessage{GroupName: proto.String("Family"), Caption: proto.String("join us")}}, "[group invite] Family join us"},
		"buttons":       {&waProto.Message{ButtonsMessage: &waE2E.ButtonsMessage{ContentText: proto.String("Choose")}}, "Choose"},
		"list":          {&waProto.Message{ListMessage: &waE2E.ListMessage{Title: proto.String("Menu"), Description: proto.String("Pick one")}}, "Menu\nPick one"},
		"interactive":   {&waProto.Message{InteractiveMessage: &waE2E.InteractiveMessage{Body: &waE2E.InteractiveMessage_Body{Text: proto.String("Your parcel")}}}, "Your parcel"},
		"template":      {&waProto.Message{TemplateMessage: &waE2E.TemplateMessage{HydratedTemplate: &waE2E.TemplateMessage_HydratedFourRowTemplate{HydratedContentText: proto.String("Your code")}}}, "Your code"},
		"button answer": {&waProto.Message{TemplateButtonReplyMessage: &waE2E.TemplateButtonReplyMessage{SelectedDisplayText: proto.String("Yes")}}, "Yes"},
	}
	st, err := newMessageStoreAt(filepath.Join(t.TempDir(), "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	sender := types.NewJID("700000000000001", types.HiddenUserServer)
	group := types.NewJID("1", types.GroupServer)
	client := &whatsmeow.Client{Store: &store.Device{}}
	for _, chat := range []types.JID{sender, group} {
		if err := st.StoreChat(chat.String(), "Name", time.Unix(1, 0)); err != nil {
			t.Fatal(err)
		}
		for name, k := range kinds {
			id := strings.ReplaceAll(name, " ", "") + chat.Server
			evt := &events.Message{RawMessage: proto.Clone(k.msg).(*waProto.Message), Info: types.MessageInfo{
				ID: id, Timestamp: time.Unix(1000, 0), MessageSource: types.MessageSource{Chat: chat, Sender: sender}}}
			handleMessage(client, st, evt.UnwrapRaw(), waLog.Noop)
			var got string
			var fromMe bool
			if err := st.db.QueryRow("SELECT content, is_from_me FROM messages WHERE id = ? AND chat_jid = ?", id, chat.String()).Scan(&got, &fromMe); err != nil {
				t.Errorf("%s in %s was not stored: %v", name, chat.Server, err)
			} else if got != k.want || fromMe {
				t.Errorf("%s in %s: stored %q (from me %v), want %q", name, chat.Server, got, fromMe, k.want)
			}
		}
	}
}

func TestAMessageThatIsNotStoredIsNamed(t *testing.T) {
	msg := &waProto.Message{PollUpdateMessage: &waE2E.PollUpdateMessage{}, MessageContextInfo: &waE2E.MessageContextInfo{}}
	if got := messageKinds(msg); got != "pollUpdateMessage" {
		t.Errorf("got %q", got)
	}
}
