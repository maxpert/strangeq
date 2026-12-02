package clusterproposal

import (
	"bytes"
	"testing"

	"github.com/maxpert/amqp-go/internal/bufpool"

	"github.com/stretchr/testify/require"
)

// pooledOwned writes n bytes (prefix included) into pooled storage the way
// the clusterqueue encoder does and adopts it.
func pooledOwned(t *testing.T, n int, fill byte) (*Owned, []byte) {
	t.Helper()
	backing := Storage(n)
	require.NotNil(t, backing)
	frame := append(backing[:PrefixBytes:n], bytes.Repeat([]byte{fill}, n-PrefixBytes)...)
	require.Equal(t, n, cap(frame))
	owned, err := AdoptPooled(backing, len(frame))
	require.NoError(t, err)
	return owned, backing[:n]
}

// Finish is the only point that recycles, and only for a submission that
// never escaped. The recycled storage is poisoned under race/poolpoison builds.
func TestPooledSubmissionRecyclesOnlyUnescapedStorage(t *testing.T) {
	const n = 5*poolGranule - 100 // class 4, unused by other tests in this package
	owned, backing := pooledOwned(t, n, 0x3c)
	submission, err := owned.Begin()
	require.NoError(t, err)
	command := submission.Command()
	require.Equal(t, bytes.Repeat([]byte{0x3c}, n-PrefixBytes), command)
	require.Same(t, &backing[PrefixBytes], &command[0], "adoption copies nothing")
	_, err = submission.Take(bytes.Repeat([]byte{1}, PrefixBytes))
	require.NoError(t, err)
	submission.Finish()
	require.Nil(t, submission.Command())
	recycled := Storage(n)
	require.Same(t, &backing[:1][0], &recycled[:1][0], "an unescaped submission returns its storage at Finish")
	if bufpool.Poisoned {
		require.Equal(t, bytes.Repeat([]byte{0xA5}, n), recycled[:n], "released storage is poisoned")
	}
	submission.Finish() // idempotent: a second Finish must not release twice
	require.NotSame(t, &backing[:1][0], &Storage(n)[:1][0], "storage was handed out twice")

	release(recycled)
	escaped, escapedBacking := pooledOwned(t, n, 0x5a)
	require.Same(t, &backing[:1][0], &escapedBacking[0])
	require.Equal(t, make([]byte, PrefixBytes), escapedBacking[:PrefixBytes], "reused storage gets a zeroed key prefix")
	submission, err = escaped.Begin()
	require.NoError(t, err)
	submission.Escape()
	submission.Finish()
	require.Equal(t, bytes.Repeat([]byte{0x5a}, n-PrefixBytes), escapedBacking[PrefixBytes:n],
		"escaped storage may still be read by a transport and must not be recycled or poisoned")
	require.NotSame(t, &escapedBacking[:1][0], &Storage(n)[:1][0])
}

func TestAdoptPooledRejectsInvalidStorage(t *testing.T) {
	_, err := AdoptPooled(Storage(MinPooledBytes), PrefixBytes)
	require.Error(t, err)
	_, err = AdoptPooled(Storage(MinPooledBytes), 2*poolGranule)
	require.Error(t, err, "n beyond the storage capacity")
}
