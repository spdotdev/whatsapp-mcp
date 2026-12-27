package main

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// messageText is the text a message is stored with: what was typed, or for the kinds that
// hold no typed text (a location, a contact, a poll) one readable line. Without that line
// such a message had neither text nor a file and was dropped.
func messageText(msg *waE2E.Message) string {
	msg = unwrapMessage(msg)
	if msg == nil {
		return ""
	}
	if text := extractTextContent(msg); text != "" {
		return text
	}
	switch {
	case msg.GetLocationMessage() != nil:
		l := msg.GetLocationMessage()
		return line("[location]", l.GetName(), l.GetAddress(), l.GetComment(), place(l.GetDegreesLatitude(), l.GetDegreesLongitude()))
	case msg.GetLiveLocationMessage() != nil:
		l := msg.GetLiveLocationMessage()
		return line("[live location]", l.GetCaption(), place(l.GetDegreesLatitude(), l.GetDegreesLongitude()))
	case msg.GetContactMessage() != nil:
		return contactLine(msg.GetContactMessage())
	case msg.GetContactsArrayMessage() != nil:
		var out []string
		for _, c := range msg.GetContactsArrayMessage().GetContacts() {
			out = append(out, contactLine(c))
		}
		return strings.Join(out, "\n")
	case msg.GetEventMessage() != nil:
		e := msg.GetEventMessage()
		start := ""
		if e.GetStartTime() > 0 {
			start = time.Unix(e.GetStartTime(), 0).UTC().Format("2006-01-02 15:04 UTC")
		}
		return line("[event]", e.GetName(), start, e.GetDescription(), e.GetLocation().GetName(), e.GetJoinLink())
	case msg.GetGroupInviteMessage() != nil:
		g := msg.GetGroupInviteMessage()
		return line("[group invite]", g.GetGroupName(), g.GetCaption())
	case msg.GetButtonsMessage() != nil:
		b := msg.GetButtonsMessage()
		return lines(b.GetContentText(), b.GetFooterText())
	case msg.GetListMessage() != nil:
		l := msg.GetListMessage()
		return lines(l.GetTitle(), l.GetDescription(), l.GetFooterText())
	case msg.GetInteractiveMessage() != nil:
		i := msg.GetInteractiveMessage()
		return lines(i.GetHeader().GetTitle(), i.GetBody().GetText(), i.GetFooter().GetText())
	case msg.GetTemplateMessage() != nil:
		h := msg.GetTemplateMessage().GetHydratedTemplate()
		if h == nil {
			h = msg.GetTemplateMessage().GetHydratedFourRowTemplate()
		}
		return lines(h.GetHydratedTitleText(), h.GetHydratedContentText(), h.GetHydratedFooterText())
	case msg.GetButtonsResponseMessage() != nil:
		return msg.GetButtonsResponseMessage().GetSelectedDisplayText()
	case msg.GetTemplateButtonReplyMessage() != nil:
		return msg.GetTemplateButtonReplyMessage().GetSelectedDisplayText()
	case msg.GetListResponseMessage() != nil:
		return msg.GetListResponseMessage().GetTitle()
	}
	for _, p := range []*waE2E.PollCreationMessage{msg.GetPollCreationMessage(), msg.GetPollCreationMessageV2(), msg.GetPollCreationMessageV3(), msg.GetPollCreationMessageV5()} {
		if p != nil {
			out := line("[poll]", p.GetName())
			for _, o := range p.GetOptions() {
				out += "\n- " + o.GetOptionName()
			}
			return out
		}
	}
	return ""
}

// messageKinds names the parts a message consists of, for the log line of one that is not
// stored. It never holds any of the contents.
func messageKinds(msg *waE2E.Message) string {
	var out []string
	msg.ProtoReflect().Range(func(f protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		if f.Name() != "messageContextInfo" {
			out = append(out, string(f.Name()))
		}
		return true
	})
	return strings.Join(out, ", ")
}

func contactLine(c *waE2E.ContactMessage) string {
	parts := []string{c.GetDisplayName()}
	for _, l := range strings.Split(c.GetVcard(), "\n") {
		field, value, ok := strings.Cut(strings.TrimSpace(l), ":")
		if ok && strings.Contains(strings.ToUpper(field), "TEL") {
			parts = append(parts, value)
		}
	}
	return line("[contact]", parts...)
}

func place(lat, long float64) string {
	return fmt.Sprintf("%s,%s", strconv.FormatFloat(lat, 'f', -1, 64), strconv.FormatFloat(long, 'f', -1, 64))
}

func line(kind string, parts ...string) string {
	return strings.Join(append([]string{kind}, filled(parts)...), " ")
}

func lines(parts ...string) string { return strings.Join(filled(parts), "\n") }

func filled(parts []string) []string {
	var out []string
	for _, p := range parts {
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
