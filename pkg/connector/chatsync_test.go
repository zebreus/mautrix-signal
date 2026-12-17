package connector

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"

	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"
)

func TestBackupGroup(t *testing.T) {
	self, admin, invited, inviter, knocking := uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()
	s := &SignalClient{Client: &signalmeow.Client{Store: &store.Device{DeviceData: store.DeviceData{ACI: self}}}}
	group := s.backupGroup("id", &backuppb.Group{
		MasterKey: make([]byte, libsignalgo.GroupMasterKeyLength),
		Snapshot: &backuppb.Group_GroupSnapshot{
			Title:                     &backuppb.Group_GroupAttributeBlob{Content: &backuppb.Group_GroupAttributeBlob_Title{Title: "WHY"}},
			Description:               &backuppb.Group_GroupAttributeBlob{Content: &backuppb.Group_GroupAttributeBlob_DescriptionText{DescriptionText: "camp"}},
			DisappearingMessagesTimer: &backuppb.Group_GroupAttributeBlob{Content: &backuppb.Group_GroupAttributeBlob_DisappearingMessagesDuration{DisappearingMessagesDuration: 60}},
			AvatarUrl:                 "groups/avatar",
			Version:                   7,
			AccessControl: &backuppb.Group_AccessControl{
				Attributes:        backuppb.Group_AccessControl_ADMINISTRATOR,
				Members:           backuppb.Group_AccessControl_MEMBER,
				AddFromInviteLink: backuppb.Group_AccessControl_UNSATISFIABLE,
			},
			Members: []*backuppb.Group_Member{{UserId: admin[:], Role: backuppb.Group_Member_ADMINISTRATOR, JoinedAtVersion: 1}},
			MembersPendingProfileKey: []*backuppb.Group_MemberPendingProfileKey{{
				Member: &backuppb.Group_Member{UserId: invited[:], Role: backuppb.Group_Member_DEFAULT}, AddedByUserId: inviter[:], Timestamp: 5,
			}},
			MembersPendingAdminApproval: []*backuppb.Group_MemberPendingAdminApproval{{UserId: knocking[:], Timestamp: 6}},
			MembersBanned:               []*backuppb.Group_MemberBanned{{UserId: uuid.New().NodeID()}},
		},
	})
	assert.Equal(t, &signalmeow.Group{
		GroupMasterKey:               types.SerializedGroupMasterKey("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="),
		GroupIdentifier:              "id",
		Title:                        "WHY",
		Description:                  "camp",
		AvatarPath:                   "groups/avatar",
		Revision:                     7,
		DisappearingMessagesDuration: 60,
		AccessControl: &signalmeow.GroupAccessControl{
			Attributes:        signalmeow.AccessControl_ADMINISTRATOR,
			Members:           signalmeow.AccessControl_MEMBER,
			AddFromInviteLink: signalmeow.AccessControl_UNSATISFIABLE,
		},
		Members: []*signalmeow.GroupMember{
			{ACI: admin, Role: signalmeow.GroupMember_ADMINISTRATOR, JoinedAtRevision: 1},
			{ACI: self, Role: signalmeow.GroupMember_DEFAULT},
		},
		PendingMembers: []*signalmeow.PendingMember{{
			ServiceID: libsignalgo.NewACIServiceID(invited), Role: signalmeow.GroupMember_DEFAULT, AddedByUserID: inviter, Timestamp: 5,
		}},
		RequestingMembers: []*signalmeow.RequestingMember{{ACI: knocking, Timestamp: 6}},
	}, group)
}
