package connector

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-signal/pkg/msgconv"
	"go.mau.fi/mautrix-signal/pkg/signalid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/store"
)

func text(body string) *backuppb.ChatItem_StandardMessage {
	return &backuppb.ChatItem_StandardMessage{StandardMessage: &backuppb.StandardMessage{Text: &backuppb.Text{Body: body}}}
}

func TestBackupHistory(t *testing.T) {
	const alice, bob, carol = 1, 2, 3
	acis := map[uint64]uuid.UUID{alice: uuid.New(), bob: uuid.New(), carol: uuid.New()}
	aliceACI := acis[alice]
	getACI := func(id uint64) (uuid.UUID, error) { return acis[id], nil }
	portal := &bridgev2.Portal{Portal: &database.Portal{}}
	portal.ID = "chat"

	poll := &backuppb.ChatItem{AuthorId: alice, DateSent: 100, Item: &backuppb.ChatItem_Poll{Poll: &backuppb.Poll{
		Question: "?",
		Options: []*backuppb.Poll_PollOption{
			{Option: "a", Votes: []*backuppb.Poll_PollOption_PollVote{{VoterId: bob, VoteCount: 1}}},
			{Option: "b", Votes: []*backuppb.Poll_PollOption_PollVote{{VoterId: carol, VoteCount: 2}, {VoterId: bob, VoteCount: 1}}},
		},
	}}}
	reactions := []*backuppb.Reaction{{AuthorId: bob, Emoji: "👍", SentTimestamp: 450}}
	edited := &backuppb.ChatItem{
		AuthorId: alice, DateSent: 400,
		Item: &backuppb.ChatItem_StandardMessage{StandardMessage: &backuppb.StandardMessage{
			Text: &backuppb.Text{Body: "third"}, Reactions: reactions,
		}},
		Revisions: []*backuppb.ChatItem{
			{AuthorId: alice, DateSent: 200, Item: text("first")},
			{AuthorId: alice, DateSent: 300, Item: text("second")},
		},
	}
	reply := &backuppb.ChatItem{AuthorId: bob, DateSent: 350, Item: &backuppb.ChatItem_StandardMessage{StandardMessage: &backuppb.StandardMessage{
		Text:  &backuppb.Text{Body: "reply"},
		Quote: &backuppb.Quote{TargetSentTimestamp: ptr.Ptr[uint64](300), AuthorId: alice},
	}}}
	pollEnd := &backuppb.ChatItem{AuthorId: alice, DateSent: 500, Item: &backuppb.ChatItem_UpdateMessage{UpdateMessage: &backuppb.ChatUpdateMessage{
		Update: &backuppb.ChatUpdateMessage_PollTerminate{PollTerminate: &backuppb.PollTerminateUpdate{TargetSentTimestamp: 100}},
	}}}

	// Sorted by the latest version, like the backup store returns them.
	items := []*backuppb.ChatItem{poll, reply, edited, pollEnd}
	h, err := (&SignalClient{}).newBackupHistory(portal, items, getACI)
	require.NoError(t, err)

	first := edited.Revisions[0]
	assert.Equal(t, []*backuppb.ChatItem{poll, first, reply, pollEnd}, items)
	assert.Equal(t, reactions, first.GetStandardMessage().Reactions)

	quote, err := h.quote(reply)
	require.NoError(t, err)
	assert.Equal(t, uint64(200), quote.GetId())
	assert.Equal(t, aliceACI[:], quote.GetAuthorAciBinary())

	type event struct {
		sender  uuid.UUID
		sent    uint64
		content string
	}
	var got []event
	for _, evt := range h.events {
		var content string
		switch c := evt.Event.(type) {
		case *signalpb.EditMessage:
			assert.Equal(t, evt.Info.ServerTimestamp, c.DataMessage.GetTimestamp())
			content = "edit " + c.DataMessage.GetBody()
			assert.Equal(t, map[string]uint64{"second": 200, "third": 300}[c.DataMessage.GetBody()], c.GetTargetSentTimestamp())
		case *signalpb.DataMessage:
			assert.Equal(t, evt.Info.ServerTimestamp, c.GetTimestamp())
			if c.PollVote != nil {
				assert.Equal(t, uint64(100), c.PollVote.GetTargetSentTimestamp())
				assert.Equal(t, aliceACI[:], c.PollVote.GetTargetAuthorAciBinary())
				content = "vote"
				for _, i := range c.PollVote.OptionIndexes {
					content += " " + string(rune('a'+i))
				}
			} else {
				assert.Equal(t, uint64(100), c.PollTerminate.GetTargetSentTimestamp())
				content = "end"
			}
		}
		assert.Equal(t, string(portal.ID), evt.Info.ChatID)
		got = append(got, event{evt.Info.Sender, evt.Info.ServerTimestamp, content})
	}
	assert.Equal(t, []event{
		{acis[bob], 101, "vote a b"},
		{acis[carol], 101, "vote b"},
		{acis[alice], 300, "edit second"},
		{acis[alice], 400, "edit third"},
		{acis[alice], 500, "end"},
	}, got)
}

func update(u *backuppb.ChatUpdateMessage) *backuppb.ChatItem_UpdateMessage {
	return &backuppb.ChatItem_UpdateMessage{UpdateMessage: u}
}

func TestBackupHistoryConvert(t *testing.T) {
	const self, alice = 1, 2
	acis := map[uint64]uuid.UUID{self: uuid.New(), alice: uuid.New()}
	portal := &bridgev2.Portal{Portal: &database.Portal{}}
	portal.Disappear = database.DisappearingSetting{Type: event.DisappearingTypeAfterRead, Timer: 24 * time.Hour}
	s := &SignalClient{
		Main:   &SignalConnector{Bridge: &bridgev2.Bridge{}, MsgConv: &msgconv.MessageConverter{}},
		Client: &signalmeow.Client{Store: &store.Device{DeviceData: store.DeviceData{ACI: acis[self]}}},
	}
	edited := &backuppb.ChatItem{AuthorId: alice, DateSent: 300, Item: text("second"), Revisions: []*backuppb.ChatItem{
		{AuthorId: alice, DateSent: 200, Item: text("first")},
	}}
	h, err := s.newBackupHistory(portal, []*backuppb.ChatItem{edited}, func(id uint64) (uuid.UUID, error) { return acis[id], nil })
	require.NoError(t, err)

	viewOnce := &backuppb.ChatItem_ViewOnceMessage{ViewOnceMessage: &backuppb.ViewOnceMessage{}}
	for _, test := range []struct {
		item    *backuppb.ChatItem
		body    string
		replyTo networkid.MessageID
	}{
		{&backuppb.ChatItem{AuthorId: alice, Item: update(&backuppb.ChatUpdateMessage{
			Update: &backuppb.ChatUpdateMessage_PollTerminate{PollTerminate: &backuppb.PollTerminateUpdate{}},
		})}, "", ""},
		{&backuppb.ChatItem{AuthorId: alice, Item: update(&backuppb.ChatUpdateMessage{
			Update: &backuppb.ChatUpdateMessage_SimpleUpdate{SimpleUpdate: &backuppb.SimpleChatUpdate{}},
		})}, "", ""},
		{&backuppb.ChatItem{AuthorId: alice, Item: update(&backuppb.ChatUpdateMessage{
			Update: &backuppb.ChatUpdateMessage_ExpirationTimerChange{
				ExpirationTimerChange: &backuppb.ExpirationTimerChatUpdate{ExpiresInMs: 24 * 60 * 60 * 1000},
			},
		})}, "Set the disappearing message timer to 1 day", ""},
		{&backuppb.ChatItem{AuthorId: self, Item: update(&backuppb.ChatUpdateMessage{
			Update: &backuppb.ChatUpdateMessage_PinMessage{PinMessage: &backuppb.PinMessageUpdate{TargetSentTimestamp: 300, AuthorId: alice}},
		})}, "Pinned a message", signalid.MakeMessageID(acis[alice], 200)},
		{&backuppb.ChatItem{AuthorId: alice, Item: update(&backuppb.ChatUpdateMessage{
			Update: &backuppb.ChatUpdateMessage_IndividualCall{IndividualCall: &backuppb.IndividualCall{
				Type: backuppb.IndividualCall_VIDEO_CALL, State: backuppb.IndividualCall_MISSED,
			}},
		})}, "Missed video call", ""},
		{&backuppb.ChatItem{AuthorId: self, Item: update(&backuppb.ChatUpdateMessage{
			Update: &backuppb.ChatUpdateMessage_IndividualCall{IndividualCall: &backuppb.IndividualCall{
				Direction: backuppb.IndividualCall_OUTGOING, State: backuppb.IndividualCall_NOT_ACCEPTED,
			}},
		})}, "Unanswered voice call", ""},
		{&backuppb.ChatItem{AuthorId: self, Item: update(&backuppb.ChatUpdateMessage{
			Update: &backuppb.ChatUpdateMessage_GroupChange{GroupChange: &backuppb.GroupChangeChatUpdate{
				Updates: []*backuppb.GroupChangeChatUpdate_Update{
					{Update: &backuppb.GroupChangeChatUpdate_Update_GroupV2MigrationUpdate{GroupV2MigrationUpdate: &backuppb.GroupV2MigrationUpdate{}}},
					{Update: &backuppb.GroupChangeChatUpdate_Update_GroupV2MigrationDroppedMembersUpdate{
						GroupV2MigrationDroppedMembersUpdate: &backuppb.GroupV2MigrationDroppedMembersUpdate{DroppedMembersCount: 2},
					}},
				},
			}},
		})}, "This group was upgraded to a New Group. 2 members couldn't be added to the New Group and have been removed.", ""},
		{&backuppb.ChatItem{AuthorId: alice, Item: &backuppb.ChatItem_RemoteDeletedMessage{RemoteDeletedMessage: &backuppb.RemoteDeletedMessage{}}},
			"This message was deleted.", ""},
		{&backuppb.ChatItem{AuthorId: alice, Item: viewOnce}, "View-once media is no longer available.", ""},
		{&backuppb.ChatItem{AuthorId: self, Item: viewOnce}, "Sent a view-once message.", ""},
	} {
		cm, _, err := h.convert(context.Background(), test.item, acis[test.item.AuthorId], make(msgconv.AttachmentMap))
		require.NoError(t, err)
		if test.body == "" {
			assert.Nil(t, cm)
			continue
		}
		require.Len(t, cm.Parts, 1)
		assert.Equal(t, test.body, cm.Parts[0].Content.Body)
		assert.Equal(t, event.MsgNotice, cm.Parts[0].Content.MsgType)
		assert.False(t, cm.Parts[0].DontBridge)
		if test.replyTo != "" {
			assert.Equal(t, test.replyTo, cm.ReplyTo.MessageID)
		}
	}

	// Live, text replies to stories arrive as plain messages.
	storyReply := &backuppb.ChatItem{AuthorId: alice, Item: &backuppb.ChatItem_DirectStoryReplyMessage{DirectStoryReplyMessage: &backuppb.DirectStoryReplyMessage{
		Reply: &backuppb.DirectStoryReplyMessage_TextReply_{TextReply: &backuppb.DirectStoryReplyMessage_TextReply{Text: &backuppb.Text{Body: "nice"}}},
	}}}
	cm, _, err := h.convert(context.Background(), storyReply, acis[alice], make(msgconv.AttachmentMap))
	require.NoError(t, err)
	require.Len(t, cm.Parts, 1)
	assert.Equal(t, event.MsgText, cm.Parts[0].Content.MsgType)
	assert.Equal(t, "nice", cm.Parts[0].Content.Body)
}

func TestBackupHistoryReceipts(t *testing.T) {
	const self, alice, bob = 1, 2, 3
	acis := map[uint64]uuid.UUID{self: uuid.New(), alice: uuid.New(), bob: uuid.New()}
	portal := &bridgev2.Portal{Portal: &database.Portal{}}
	portal.ID = "chat"
	s := &SignalClient{Client: &signalmeow.Client{Store: &store.Device{DeviceData: store.DeviceData{ACI: acis[self]}}}}
	outgoing := func(statuses ...*backuppb.SendStatus) *backuppb.ChatItem_Outgoing {
		return &backuppb.ChatItem_Outgoing{Outgoing: &backuppb.ChatItem_OutgoingMessageDetails{SendStatus: statuses}}
	}
	read := &backuppb.SendStatus_Read_{Read: &backuppb.SendStatus_Read{}}
	viewed := &backuppb.SendStatus_Viewed_{Viewed: &backuppb.SendStatus_Viewed{}}
	delivered := &backuppb.SendStatus_Delivered_{Delivered: &backuppb.SendStatus_Delivered{}}

	items := []*backuppb.ChatItem{
		// Sent under the timestamp of its first version.
		{AuthorId: self, DateSent: 300, Item: text("edited"), Revisions: []*backuppb.ChatItem{{AuthorId: self, DateSent: 200, Item: text("first")}},
			DirectionalDetails: outgoing(&backuppb.SendStatus{RecipientId: alice, DeliveryStatus: read}, &backuppb.SendStatus{RecipientId: bob, DeliveryStatus: delivered})},
		{AuthorId: self, DateSent: 100, Item: text("older"),
			DirectionalDetails: outgoing(&backuppb.SendStatus{RecipientId: alice, DeliveryStatus: read}, &backuppb.SendStatus{RecipientId: bob, DeliveryStatus: viewed})},
		// Not a message that can be read.
		{AuthorId: self, DateSent: 400, Item: update(&backuppb.ChatUpdateMessage{
			Update: &backuppb.ChatUpdateMessage_PollTerminate{PollTerminate: &backuppb.PollTerminateUpdate{}},
		}), DirectionalDetails: outgoing(&backuppb.SendStatus{RecipientId: alice, DeliveryStatus: read})},
	}
	h, err := s.newBackupHistory(portal, items, func(id uint64) (uuid.UUID, error) { return acis[id], nil })
	require.NoError(t, err)

	got := make(map[uuid.UUID]networkid.MessageID)
	for reader, receipt := range h.receipts {
		assert.Equal(t, bridgev2.RemoteEventReadReceipt, receipt.GetType())
		assert.Equal(t, portal.PortalKey, receipt.GetPortalKey())
		assert.Equal(t, signalid.MakeUserID(reader), receipt.GetSender().Sender)
		got[reader] = receipt.GetLastReceiptTarget()
	}
	assert.Equal(t, map[uuid.UUID]networkid.MessageID{
		acis[alice]: signalid.MakeMessageID(acis[self], 200),
		acis[bob]:   signalid.MakeMessageID(acis[self], 100),
	}, got)
}

// Failed attachments are marked, so that a later backup can bring them back.
func TestBackupHistoryMarksFailedAttachments(t *testing.T) {
	alice := uuid.New()
	s := &SignalClient{
		Main:   &SignalConnector{Bridge: &bridgev2.Bridge{}, MsgConv: &msgconv.MessageConverter{}},
		Client: &signalmeow.Client{Store: &store.Device{}},
	}
	h, err := s.newBackupHistory(&bridgev2.Portal{Portal: &database.Portal{}}, nil, func(uint64) (uuid.UUID, error) { return alice, nil })
	require.NoError(t, err)
	withAttachment := &backuppb.ChatItem{Item: &backuppb.ChatItem_StandardMessage{StandardMessage: &backuppb.StandardMessage{
		Text: &backuppb.Text{Body: "caption"},
		// Not on the transit CDN anymore.
		Attachments: []*backuppb.MessageAttachment{{Pointer: &backuppb.FilePointer{LocatorInfo: &backuppb.FilePointer_LocatorInfo{}}}},
	}}}
	for _, test := range []struct {
		item   *backuppb.ChatItem
		failed bool
	}{
		{withAttachment, true},
		{&backuppb.ChatItem{Item: text("hi")}, false},
	} {
		cm, _, err := h.convert(context.Background(), test.item, alice, make(msgconv.AttachmentMap))
		require.NoError(t, err)
		require.Len(t, cm.Parts, 1)
		assert.Equal(t, test.failed, cm.Parts[0].DBMetadata.(*signalid.MessageMetadata).AttachmentFailed)
	}
}
