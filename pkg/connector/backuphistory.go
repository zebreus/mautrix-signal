package connector

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-signal/pkg/msgconv"
	"go.mau.fi/mautrix-signal/pkg/signalid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
)

// backupHistory converts the items of a backup the way the bridge converts live messages and events.
// Earlier versions of edited messages, poll votes, poll ends and read receipts refer to messages
// that only exist once the backfill has sent them, so they are kept as the live events that Signal
// would have sent, and replayed through the live event handlers after the backfill.
type backupHistory struct {
	s      *SignalClient
	portal *bridgev2.Portal
	getACI func(recipientID uint64) (uuid.UUID, error)
	// The timestamp of the first version of each version of an edited message.
	firstSent map[backupVersion]uint64
	events    []*Bv2ChatEvent
	// The receipt of each recipient of outgoing messages for the newest message that they read.
	receipts map[uuid.UUID]*Bv2Receipt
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
	h := &backupHistory{
		s: s, portal: portal, getACI: getACI,
		firstSent: make(map[backupVersion]uint64), receipts: make(map[uuid.UUID]*Bv2Receipt),
	}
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
		} else if err = h.addReceipts(item); err != nil {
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

// addReceipts keeps the receipts of the recipients of an outgoing message that read it, unless they
// read a newer message. Matrix only has the newest receipt of each user.
func (h *backupHistory) addReceipts(item *backuppb.ChatItem) error {
	statuses := item.GetOutgoing().GetSendStatus()
	if len(statuses) == 0 || item.GetUpdateMessage() != nil {
		return nil
	}
	author, sent, err := h.target(item.AuthorId, item.DateSent)
	if err != nil {
		return err
	}
	msgID := signalid.MakeMessageID(author, sent)
	msgTS := time.UnixMilli(int64(sent))
	for _, status := range statuses {
		if status.GetRead() == nil && status.GetViewed() == nil {
			continue
		}
		reader, err := h.getACI(status.RecipientId)
		if err != nil {
			return err
		} else if receipt := h.receipts[reader]; reader == uuid.Nil || (receipt != nil && !receipt.LastTS.Before(msgTS)) {
			continue
		}
		h.receipts[reader] = &Bv2Receipt{
			Type:   signalpb.ReceiptMessage_READ,
			Chat:   h.portal.PortalKey,
			Sender: h.s.makeEventSender(reader),
			LastTS: msgTS,
			LastID: msgID,
			IDs:    []networkid.MessageID{msgID},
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

// convert converts an item the way the bridge converts the same message or event live. Items that
// are part of the history convert to nil.
func (h *backupHistory) convert(
	ctx context.Context, item *backuppb.ChatItem, sender uuid.UUID, attMap msgconv.AttachmentMap,
) (*bridgev2.ConvertedMessage, []*backuppb.Reaction, error) {
	var dm *signalpb.DataMessage
	var reactions []*backuppb.Reaction
	update := item.GetUpdateMessage()
	switch {
	case update.GetPollTerminate() != nil:
		return nil, nil, nil
	case update.GetExpirationTimerChange() != nil:
		dm = &signalpb.DataMessage{
			Flags:       ptr.Ptr(uint32(signalpb.DataMessage_EXPIRATION_TIMER_UPDATE)),
			ExpireTimer: ptr.Ptr(uint32(update.GetExpirationTimerChange().ExpiresInMs / 1000)),
		}
	case update.GetPinMessage() != nil:
		pin := update.GetPinMessage()
		author, sent, err := h.target(pin.AuthorId, pin.TargetSentTimestamp)
		if err != nil {
			return nil, nil, err
		}
		dm = &signalpb.DataMessage{
			PinMessage: &signalpb.DataMessage_PinMessage{TargetAuthorAciBinary: author[:], TargetSentTimestamp: &sent},
		}
	case update != nil:
		text, err := h.describe(ctx, update)
		return notice(text), nil, err
	case item.GetRemoteDeletedMessage() != nil:
		return notice("This message was deleted."), nil, nil
	case item.GetAdminDeletedMessage() != nil:
		admin, err := h.recipientName(ctx, item.GetAdminDeletedMessage().AdminId)
		return notice(fmt.Sprintf("This message was deleted by %s.", admin)), nil, err
	default:
		dm, reactions = msgconv.BackupToDataMessage(item, attMap)
		if dm == nil {
			return nil, nil, nil
		}
		var err error
		dm.Quote, err = h.quote(item)
		if err != nil {
			return nil, nil, err
		}
	}
	return h.s.Main.MsgConv.ToMatrix(ctx, h.s.Client, h.portal, sender, h.s.Main.Bridge.Bot, dm, attMap), reactions, nil
}

func notice(text string) *bridgev2.ConvertedMessage {
	if text == "" {
		return nil
	}
	return &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{
		Type:    event.EventMessage,
		Content: &event.MessageEventContent{MsgType: event.MsgNotice, Body: text},
	}}}
}

// quote returns the quote of a message as Signal sends it live.
func (h *backupHistory) quote(item *backuppb.ChatItem) (*signalpb.DataMessage_Quote, error) {
	quote := item.GetStandardMessage().GetQuote()
	if quote.GetTargetSentTimestamp() == 0 {
		return nil, nil
	}
	author, sent, err := h.target(quote.AuthorId, quote.GetTargetSentTimestamp())
	if err != nil || author == uuid.Nil {
		return nil, err
	}
	return &signalpb.DataMessage_Quote{Id: &sent, AuthorAciBinary: author[:]}, nil
}

// target returns the author of a message that another message refers to, and when the version of
// it that the backfill sends was sent.
func (h *backupHistory) target(authorID, sent uint64) (uuid.UUID, uint64, error) {
	if first, ok := h.firstSent[backupVersion{authorID, sent}]; ok {
		sent = first
	}
	author, err := h.getACI(authorID)
	return author, sent, err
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
	for _, receipt := range h.receipts {
		h.portal.Internal().HandleRemoteEvent(ctx, h.s.UserLogin, receipt.GetType(), receipt)
	}
}
