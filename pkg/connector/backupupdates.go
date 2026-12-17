package connector

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/util/exfmt"
	"maunium.net/go/mautrix/bridgev2"

	"go.mau.fi/mautrix-signal/pkg/signalid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
)

// describe returns the text Signal shows for a call or a group change. Live, the bridge only says
// that calls ring and end, and bridges group changes to the room state, which has no history to
// backfill into.
func (h *backupHistory) describe(ctx context.Context, update *backuppb.ChatUpdateMessage) (string, error) {
	switch update := update.Update.(type) {
	case *backuppb.ChatUpdateMessage_IndividualCall:
		return describeIndividualCall(update.IndividualCall), nil
	case *backuppb.ChatUpdateMessage_GroupCall:
		return h.describeGroupCall(ctx, update.GroupCall)
	case *backuppb.ChatUpdateMessage_GroupChange:
		sentences := make([]string, len(update.GroupChange.Updates))
		for i, groupUpdate := range update.GroupChange.Updates {
			sentences[i] = h.describeGroupUpdate(ctx, groupUpdate)
		}
		return strings.Join(sentences, " "), nil
	}
	return "", nil
}

func describeIndividualCall(call *backuppb.IndividualCall) string {
	kind := "voice"
	if call.Type == backuppb.IndividualCall_VIDEO_CALL {
		kind = "video"
	}
	outgoing := call.Direction == backuppb.IndividualCall_OUTGOING
	state := "Incoming"
	switch {
	case call.State == backuppb.IndividualCall_MISSED, call.State == backuppb.IndividualCall_MISSED_NOTIFICATION_PROFILE:
		state = "Missed"
	case call.State == backuppb.IndividualCall_NOT_ACCEPTED && outgoing:
		state = "Unanswered"
	case call.State == backuppb.IndividualCall_NOT_ACCEPTED:
		state = "Declined"
	case outgoing:
		state = "Outgoing"
	}
	return fmt.Sprintf("%s %s call", state, kind)
}

func (h *backupHistory) describeGroupCall(ctx context.Context, call *backuppb.GroupCall) (string, error) {
	starter := call.StartedCallRecipientId
	if starter == nil {
		starter = call.RingerRecipientId
	}
	text := "Group call"
	if starter != nil {
		name, err := h.recipientName(ctx, *starter)
		if err != nil {
			return "", err
		}
		text = name + " started a group call"
	}
	switch call.State {
	case backuppb.GroupCall_JOINED, backuppb.GroupCall_ACCEPTED:
		text += " (joined)"
	case backuppb.GroupCall_DECLINED:
		text += " (declined)"
	case backuppb.GroupCall_MISSED, backuppb.GroupCall_MISSED_NOTIFICATION_PROFILE:
		text += " (missed)"
	}
	return text, nil
}

var accessLevels = map[backuppb.GroupV2AccessLevel]string{
	backuppb.GroupV2AccessLevel_ANY:           "Anyone",
	backuppb.GroupV2AccessLevel_MEMBER:        "All members",
	backuppb.GroupV2AccessLevel_ADMINISTRATOR: "Only admins",
}

func accessLevel(level backuppb.GroupV2AccessLevel) string {
	if name, ok := accessLevels[level]; ok {
		return name
	}
	return "No one"
}

func onOff(on bool) string {
	if on {
		return "on"
	}
	return "off"
}

func (h *backupHistory) describeGroupUpdate(ctx context.Context, update *backuppb.GroupChangeChatUpdate_Update) string {
	name := func(aci []byte) string { return h.name(ctx, aci) }
	self := h.s.Client.Store.ACI[:]
	switch u := update.Update.(type) {
	case *backuppb.GroupChangeChatUpdate_Update_GroupCreationUpdate:
		return fmt.Sprintf("%s created the group.", name(u.GroupCreationUpdate.UpdaterAci))
	case *backuppb.GroupChangeChatUpdate_Update_GroupNameUpdate:
		if u.GroupNameUpdate.NewGroupName == nil {
			return fmt.Sprintf("%s removed the group name.", name(u.GroupNameUpdate.UpdaterAci))
		}
		return fmt.Sprintf("%s changed the group name to \"%s\".", name(u.GroupNameUpdate.UpdaterAci), *u.GroupNameUpdate.NewGroupName)
	case *backuppb.GroupChangeChatUpdate_Update_GroupAvatarUpdate:
		if u.GroupAvatarUpdate.WasRemoved {
			return fmt.Sprintf("%s removed the group avatar.", name(u.GroupAvatarUpdate.UpdaterAci))
		}
		return fmt.Sprintf("%s changed the group avatar.", name(u.GroupAvatarUpdate.UpdaterAci))
	case *backuppb.GroupChangeChatUpdate_Update_GroupDescriptionUpdate:
		if u.GroupDescriptionUpdate.NewDescription == nil {
			return fmt.Sprintf("%s removed the group description.", name(u.GroupDescriptionUpdate.UpdaterAci))
		}
		return fmt.Sprintf("%s changed the group description to \"%s\".", name(u.GroupDescriptionUpdate.UpdaterAci), *u.GroupDescriptionUpdate.NewDescription)
	case *backuppb.GroupChangeChatUpdate_Update_GroupMembershipAccessLevelChangeUpdate:
		return fmt.Sprintf("%s changed who can edit group membership to \"%s\".", name(u.GroupMembershipAccessLevelChangeUpdate.UpdaterAci), accessLevel(u.GroupMembershipAccessLevelChangeUpdate.AccessLevel))
	case *backuppb.GroupChangeChatUpdate_Update_GroupAttributesAccessLevelChangeUpdate:
		return fmt.Sprintf("%s changed who can edit group info to \"%s\".", name(u.GroupAttributesAccessLevelChangeUpdate.UpdaterAci), accessLevel(u.GroupAttributesAccessLevelChangeUpdate.AccessLevel))
	case *backuppb.GroupChangeChatUpdate_Update_GroupMemberLabelAccessLevelChangeUpdate:
		return fmt.Sprintf("%s changed who can edit member labels to \"%s\".", name(u.GroupMemberLabelAccessLevelChangeUpdate.UpdaterAci), accessLevel(u.GroupMemberLabelAccessLevelChangeUpdate.AccessLevel))
	case *backuppb.GroupChangeChatUpdate_Update_GroupAnnouncementOnlyChangeUpdate:
		senders := "all members"
		if u.GroupAnnouncementOnlyChangeUpdate.IsAnnouncementOnly {
			senders = "only admins"
		}
		return fmt.Sprintf("%s changed the group settings to allow %s to send messages.", name(u.GroupAnnouncementOnlyChangeUpdate.UpdaterAci), senders)
	case *backuppb.GroupChangeChatUpdate_Update_GroupAdminStatusUpdate:
		if u.GroupAdminStatusUpdate.WasAdminStatusGranted {
			return fmt.Sprintf("%s made %s an admin.", name(u.GroupAdminStatusUpdate.UpdaterAci), name(u.GroupAdminStatusUpdate.MemberAci))
		}
		return fmt.Sprintf("%s revoked admin privileges from %s.", name(u.GroupAdminStatusUpdate.UpdaterAci), name(u.GroupAdminStatusUpdate.MemberAci))
	case *backuppb.GroupChangeChatUpdate_Update_GroupMemberLeftUpdate:
		return fmt.Sprintf("%s left the group.", name(u.GroupMemberLeftUpdate.Aci))
	case *backuppb.GroupChangeChatUpdate_Update_GroupMemberRemovedUpdate:
		return fmt.Sprintf("%s removed %s.", name(u.GroupMemberRemovedUpdate.RemoverAci), name(u.GroupMemberRemovedUpdate.RemovedAci))
	case *backuppb.GroupChangeChatUpdate_Update_SelfInvitedToGroupUpdate:
		return fmt.Sprintf("%s invited %s to the group.", name(u.SelfInvitedToGroupUpdate.InviterAci), name(self))
	case *backuppb.GroupChangeChatUpdate_Update_SelfInvitedOtherUserToGroupUpdate:
		return fmt.Sprintf("%s invited %s to the group.", name(self), name(u.SelfInvitedOtherUserToGroupUpdate.InviteeServiceId))
	case *backuppb.GroupChangeChatUpdate_Update_GroupUnknownInviteeUpdate:
		invitations := exfmt.Pluralizable("invitation")(int(u.GroupUnknownInviteeUpdate.InviteeCount))
		return fmt.Sprintf("%s sent %s to the group.", name(u.GroupUnknownInviteeUpdate.InviterAci), invitations)
	case *backuppb.GroupChangeChatUpdate_Update_GroupInvitationAcceptedUpdate:
		if u.GroupInvitationAcceptedUpdate.InviterAci == nil {
			return fmt.Sprintf("%s accepted an invitation to the group.", name(u.GroupInvitationAcceptedUpdate.NewMemberAci))
		}
		return fmt.Sprintf("%s accepted an invitation to the group from %s.", name(u.GroupInvitationAcceptedUpdate.NewMemberAci), name(u.GroupInvitationAcceptedUpdate.InviterAci))
	case *backuppb.GroupChangeChatUpdate_Update_GroupInvitationDeclinedUpdate:
		return fmt.Sprintf("%s declined an invitation to the group.", name(u.GroupInvitationDeclinedUpdate.InviteeAci))
	case *backuppb.GroupChangeChatUpdate_Update_GroupMemberJoinedUpdate:
		return fmt.Sprintf("%s joined the group.", name(u.GroupMemberJoinedUpdate.NewMemberAci))
	case *backuppb.GroupChangeChatUpdate_Update_GroupMemberAddedUpdate:
		return fmt.Sprintf("%s added %s.", name(u.GroupMemberAddedUpdate.UpdaterAci), name(u.GroupMemberAddedUpdate.NewMemberAci))
	case *backuppb.GroupChangeChatUpdate_Update_GroupSelfInvitationRevokedUpdate:
		return fmt.Sprintf("%s revoked the invitation of %s.", name(u.GroupSelfInvitationRevokedUpdate.RevokerAci), name(self))
	case *backuppb.GroupChangeChatUpdate_Update_GroupInvitationRevokedUpdate:
		invitees := make([]string, len(u.GroupInvitationRevokedUpdate.Invitees))
		for i, invitee := range u.GroupInvitationRevokedUpdate.Invitees {
			invitees[i] = name(invitee.InviteeAci)
		}
		return fmt.Sprintf("%s revoked the invitations of %s.", name(u.GroupInvitationRevokedUpdate.UpdaterAci), strings.Join(invitees, ", "))
	case *backuppb.GroupChangeChatUpdate_Update_GroupJoinRequestUpdate:
		return fmt.Sprintf("%s requested to join via the group link.", name(u.GroupJoinRequestUpdate.RequestorAci))
	case *backuppb.GroupChangeChatUpdate_Update_GroupJoinRequestApprovalUpdate:
		verb := "denied"
		if u.GroupJoinRequestApprovalUpdate.WasApproved {
			verb = "approved"
		}
		return fmt.Sprintf("%s %s a request to join the group from %s.", name(u.GroupJoinRequestApprovalUpdate.UpdaterAci), verb, name(u.GroupJoinRequestApprovalUpdate.RequestorAci))
	case *backuppb.GroupChangeChatUpdate_Update_GroupJoinRequestCanceledUpdate:
		return fmt.Sprintf("%s canceled their request to join the group.", name(u.GroupJoinRequestCanceledUpdate.RequestorAci))
	case *backuppb.GroupChangeChatUpdate_Update_GroupSequenceOfRequestsAndCancelsUpdate:
		times := exfmt.Pluralizable("time")(int(u.GroupSequenceOfRequestsAndCancelsUpdate.Count))
		return fmt.Sprintf("%s requested and canceled their request to join %s.", name(u.GroupSequenceOfRequestsAndCancelsUpdate.RequestorAci), times)
	case *backuppb.GroupChangeChatUpdate_Update_GroupInviteLinkResetUpdate:
		return fmt.Sprintf("%s reset the group link.", name(u.GroupInviteLinkResetUpdate.UpdaterAci))
	case *backuppb.GroupChangeChatUpdate_Update_GroupInviteLinkEnabledUpdate:
		return fmt.Sprintf("%s turned on the group link with admin approval %s.", name(u.GroupInviteLinkEnabledUpdate.UpdaterAci), onOff(u.GroupInviteLinkEnabledUpdate.LinkRequiresAdminApproval))
	case *backuppb.GroupChangeChatUpdate_Update_GroupInviteLinkAdminApprovalUpdate:
		return fmt.Sprintf("%s turned %s admin approval for the group link.", name(u.GroupInviteLinkAdminApprovalUpdate.UpdaterAci), onOff(u.GroupInviteLinkAdminApprovalUpdate.LinkRequiresAdminApproval))
	case *backuppb.GroupChangeChatUpdate_Update_GroupInviteLinkDisabledUpdate:
		return fmt.Sprintf("%s turned off the group link.", name(u.GroupInviteLinkDisabledUpdate.UpdaterAci))
	case *backuppb.GroupChangeChatUpdate_Update_GroupMemberJoinedByLinkUpdate:
		return fmt.Sprintf("%s joined the group via the group link.", name(u.GroupMemberJoinedByLinkUpdate.NewMemberAci))
	case *backuppb.GroupChangeChatUpdate_Update_GroupV2MigrationUpdate:
		return "This group was upgraded to a New Group."
	case *backuppb.GroupChangeChatUpdate_Update_GroupV2MigrationSelfInvitedUpdate:
		return fmt.Sprintf("%s couldn't be added to the New Group and has been invited to join.", name(self))
	case *backuppb.GroupChangeChatUpdate_Update_GroupV2MigrationInvitedMembersUpdate:
		members := exfmt.Pluralizable("member")(int(u.GroupV2MigrationInvitedMembersUpdate.InvitedMembersCount))
		return fmt.Sprintf("%s couldn't be added to the New Group and have been invited to join.", members)
	case *backuppb.GroupChangeChatUpdate_Update_GroupV2MigrationDroppedMembersUpdate:
		members := exfmt.Pluralizable("member")(int(u.GroupV2MigrationDroppedMembersUpdate.DroppedMembersCount))
		return fmt.Sprintf("%s couldn't be added to the New Group and have been removed.", members)
	case *backuppb.GroupChangeChatUpdate_Update_GroupExpirationTimerUpdate:
		timer := time.Duration(u.GroupExpirationTimerUpdate.ExpiresInMs) * time.Millisecond
		if timer == 0 {
			return fmt.Sprintf("%s turned off disappearing messages.", name(u.GroupExpirationTimerUpdate.UpdaterAci))
		}
		formatted := exfmt.DurationCustom(timer, nil, exfmt.Day, time.Hour, time.Minute, time.Second)
		return fmt.Sprintf("%s set the disappearing message timer to %s.", name(u.GroupExpirationTimerUpdate.UpdaterAci), formatted)
	case *backuppb.GroupChangeChatUpdate_Update_GroupTerminateChangeUpdate:
		return fmt.Sprintf("%s ended the group.", name(u.GroupTerminateChangeUpdate.UpdaterAci))
	default:
		return fmt.Sprintf("%s updated the group.", name(update.GetGenericGroupUpdate().GetUpdaterAci()))
	}
}

// name returns the name of a Signal user as the bridge shows it.
func (h *backupHistory) name(ctx context.Context, aci []byte) string {
	if len(aci) != 16 || uuid.UUID(aci) == uuid.Nil {
		return "Unknown user"
	}
	ghost, err := h.s.Main.Bridge.GetGhostByID(ctx, signalid.MakeUserID(uuid.UUID(aci)))
	if err != nil {
		zerolog.Ctx(ctx).Err(err).Msg("Failed to get ghost for a name in the history")
		return "Unknown user"
	}
	ghost.UpdateInfoIfNecessary(ctx, h.s.UserLogin, bridgev2.RemoteEventMessage)
	if ghost.Name == "" {
		return "Unknown user"
	}
	return ghost.Name
}

func (h *backupHistory) recipientName(ctx context.Context, recipientID uint64) (string, error) {
	aci, err := h.getACI(recipientID)
	return h.name(ctx, aci[:]), err
}
