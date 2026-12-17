package connector

import (
	"cmp"
	"context"
	"slices"

	"github.com/google/uuid"
	"maunium.net/go/mautrix/bridgev2"

	"go.mau.fi/mautrix-signal/pkg/msgconv"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
)

// backupHistory is what a backup has besides messages and reactions: earlier versions of edited
// messages, poll votes and poll ends. These refer to messages that only exist once the backfill
// has sent them, so they are kept as the live events that Signal would have sent, and replayed
// through the live event handlers after the backfill.
type backupHistory struct {
	s      *SignalClient
	portal *bridgev2.Portal
	getACI func(recipientID uint64) (uuid.UUID, error)
	// The timestamp of the first version of each version of an edited message.
	firstSent map[backupVersion]uint64
	events    []*Bv2ChatEvent
}

type backupVersion struct {
	author uint64
	sent   uint64
}

// newBackupHistory takes the history out of items. It replaces edited messages with their first
// versions, and sorts the items by when they were first sent.
func (s *SignalClient) newBackupHistory(
	portal *bridgev2.Portal, items []*backuppb.ChatItem, getACI func(uint64) (uuid.UUID, error),
) (*backupHistory, error) {
	h := &backupHistory{s: s, portal: portal, getACI: getACI, firstSent: make(map[backupVersion]uint64)}
	for i, item := range items {
		author, err := getACI(item.AuthorId)
		if err != nil {
			return nil, err
		} else if author == uuid.Nil {
			continue
		}
		if terminate := item.GetUpdateMessage().GetPollTerminate(); terminate != nil {
			h.add(author, item.DateSent, &signalpb.DataMessage{
				PollTerminate: &signalpb.DataMessage_PollTerminate{TargetSentTimestamp: &terminate.TargetSentTimestamp},
			})
		} else if poll := item.GetPoll(); poll != nil {
			err = h.addVotes(author, item.DateSent, poll)
		} else if len(item.Revisions) > 0 {
			items[i] = h.addEdits(author, item)
		}
		if err != nil {
			return nil, err
		}
	}
	slices.SortStableFunc(items, func(a, b *backuppb.ChatItem) int {
		return cmp.Compare(a.DateSent, b.DateSent)
	})
	return h, nil
}

// addEdits keeps the later versions of an edited message as edits, each of the version before it,
// and returns the first version with the message's reactions.
func (h *backupHistory) addEdits(author uuid.UUID, item *backuppb.ChatItem) *backuppb.ChatItem {
	versions := append(slices.Clone(item.Revisions), item)
	for i, version := range versions {
		h.firstSent[backupVersion{item.AuthorId, version.DateSent}] = versions[0].DateSent
		if i == 0 {
			continue
		}
		dm, _ := msgconv.BackupToDataMessage(version, make(msgconv.AttachmentMap))
		h.add(author, version.DateSent, &signalpb.EditMessage{
			TargetSentTimestamp: &versions[i-1].DateSent,
			DataMessage:         dm,
		})
	}
	versions[0].GetStandardMessage().Reactions = item.GetStandardMessage().GetReactions()
	return versions[0]
}

// addVotes keeps each voter's current votes on a poll. The backup doesn't say when they voted, so
// the votes are dated just after the poll.
func (h *backupHistory) addVotes(author uuid.UUID, pollSent uint64, poll *backuppb.Poll) error {
	votes := make(map[uint64]*signalpb.DataMessage_PollVote)
	var voters []uint64
	for i, option := range poll.Options {
		for _, optionVote := range option.Votes {
			vote, ok := votes[optionVote.VoterId]
			if !ok {
				vote = &signalpb.DataMessage_PollVote{
					TargetAuthorAciBinary: author[:],
					TargetSentTimestamp:   &pollSent,
					VoteCount:             &optionVote.VoteCount,
				}
				votes[optionVote.VoterId] = vote
				voters = append(voters, optionVote.VoterId)
			}
			vote.OptionIndexes = append(vote.OptionIndexes, uint32(i))
		}
	}
	for _, voterID := range voters {
		voter, err := h.getACI(voterID)
		if err != nil {
			return err
		} else if voter != uuid.Nil {
			h.add(voter, pollSent+1, &signalpb.DataMessage{PollVote: votes[voterID]})
		}
	}
	return nil
}

func (h *backupHistory) add(sender uuid.UUID, sent uint64, content signalpb.ChatEventContent) {
	switch content := content.(type) {
	case *signalpb.DataMessage:
		content.Timestamp = &sent
	case *signalpb.EditMessage:
		content.DataMessage.Timestamp = &sent
	}
	h.events = append(h.events, &Bv2ChatEvent{
		ChatEvent: &events.ChatEvent{
			Info:  events.MessageInfo{Sender: sender, ChatID: string(h.portal.ID), ServerTimestamp: sent},
			Event: content,
		},
		s: h.s,
	})
}

// quote returns the quote of a message as Signal sends it live. It refers to the version of the
// quoted message that the backfill sends.
func (h *backupHistory) quote(item *backuppb.ChatItem) (*signalpb.DataMessage_Quote, error) {
	quote := item.GetStandardMessage().GetQuote()
	if quote.GetTargetSentTimestamp() == 0 {
		return nil, nil
	}
	author, err := h.getACI(quote.AuthorId)
	if err != nil || author == uuid.Nil {
		return nil, err
	}
	sent := quote.GetTargetSentTimestamp()
	if first, ok := h.firstSent[backupVersion{quote.AuthorId, sent}]; ok {
		sent = first
	}
	return &signalpb.DataMessage_Quote{Id: &sent, AuthorAciBinary: author[:]}, nil
}

// replay hands the history to the live event handlers in the order it happened. The backfill calls
// it after sending the messages. Without batch sending, as with Synapse, there are only forward
// backfills, which run in the portal's event loop, so nothing else happens in the chat in between.
func (h *backupHistory) replay(ctx context.Context) {
	slices.SortStableFunc(h.events, func(a, b *Bv2ChatEvent) int {
		return cmp.Compare(a.Info.ServerTimestamp, b.Info.ServerTimestamp)
	})
	for _, evt := range h.events {
		h.portal.Internal().HandleRemoteEvent(ctx, h.s.UserLogin, evt.GetType(), evt)
	}
}
