package clusterqueue

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

// A 1 KiB publish's owned command, once its submission has finished with it, is storage for the
// next one: encoding and submitting it allocates its records, not its bytes (a sixth allocation of
// 1.1 KiB when the small classes were not pooled).
func TestOwnedOneKiBPublishReusesItsCommandStorage(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation counts include the race runtime's; clusterproposal's pool tests pin reuse under -race")
	}
	record := PublishRecord{Body: bytes.Repeat([]byte{7}, 1<<10)}
	tag := PublishTag{}
	allocs := testing.AllocsPerRun(1000, func() {
		owned, err := EncodeOwnedTaggedPublishCommand("owned.small", 3, record, tag)
		require.NoError(t, err)
		submission, err := owned.Begin()
		require.NoError(t, err)
		require.Greater(t, len(submission.Command()), len(record.Body))
		submission.Finish()
	})
	require.Equal(t, float64(5), allocs, "an owned 1 KiB publish allocates no command storage")
}
