package connector

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"
)

func TestHandleMatrixMembershipIgnoresOwnJoin(t *testing.T) {
	portal := &bridgev2.Portal{Portal: &database.Portal{RoomType: database.RoomTypeDefault}}
	for _, change := range []bridgev2.MembershipChangeType{bridgev2.AcceptInvite, bridgev2.RejectInvite, bridgev2.Leave} {
		result, err := (&SignalClient{}).HandleMatrixMembership(context.Background(), &bridgev2.MatrixMembershipChange{
			MatrixRoomMeta: bridgev2.MatrixRoomMeta[*event.MemberEventContent]{
				MatrixEventBase: bridgev2.MatrixEventBase[*event.MemberEventContent]{Portal: portal},
			},
			Type: change,
		})
		assert.NoError(t, err)
		assert.Nil(t, result)
	}
}
