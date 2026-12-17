package msgconv

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
)

// ToMatrix tells by the timestamp whether view-once media is still available.
func TestBackupToDataMessageTimestamp(t *testing.T) {
	item := &backuppb.ChatItem{DateSent: 100, Item: &backuppb.ChatItem_ViewOnceMessage{ViewOnceMessage: &backuppb.ViewOnceMessage{}}}
	dm, _ := BackupToDataMessage(item, make(AttachmentMap))
	assert.Equal(t, uint64(100), dm.GetTimestamp())
}
