package cluster

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The queue machine applies AckAndClaim in every storage mode, so the
// capability doesn't follow the experimental frame-refill flag.
func TestNodeAppliesAckAndClaimIndependentOfExperimentalFlag(t *testing.T) {
	for _, experimental := range []bool{false, true} {
		node := &Node{cfg: Config{ExperimentalAckAndClaim: experimental}}
		require.True(t, node.AppliesAckAndClaim())
		require.Equal(t, experimental, node.SupportsAckAndClaim())
	}
}
