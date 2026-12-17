package connector

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"
)

func TestContactToUserInfoAbout(t *testing.T) {
	s := &SignalClient{Main: &SignalConnector{}}
	require.NoError(t, s.Main.Config.PostProcess())
	contact := &types.Recipient{Profile: types.Profile{
		Name: "Alice", About: "Hello", FetchedAt: time.UnixMilli(1),
	}}
	ui, err := s.contactToUserInfo(context.Background(), contact, "", false)
	require.NoError(t, err)
	assert.Equal(t, json.RawMessage(`"Hello"`), ui.ExtraProfile["us.zebre.about"])
	assert.Equal(t, json.RawMessage(`null`), ui.ExtraProfile["us.zebre.about_emoji"])

	// Nothing is known about those whose profile the bridge couldn't get.
	contact.Profile = types.Profile{}
	ui, err = s.contactToUserInfo(context.Background(), contact, "", false)
	require.NoError(t, err)
	assert.Nil(t, ui.ExtraProfile)
}
