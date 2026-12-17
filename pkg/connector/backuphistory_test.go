package connector

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"

	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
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
