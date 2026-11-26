package metrics

// amqp_wal_settle_drained is a GAUGE, so it must not carry a `_total` name:
// Prometheus convention reserves that suffix for counters (and `rate()` on a
// gauge is meaningless).

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestWALSettleDrained_IsNotTotalNamed(t *testing.T) {
	reg := prometheus.NewRegistry()
	c := newCollector(reg, "amqp")
	c.BindWALBookkeepingStats(func() (int, int, uint64) { return 1, 1, 7 })

	names := make(map[string]bool)
	for _, n := range gatheredFamilyNames(t, reg) {
		names[n] = true
	}

	require.True(t, names["amqp_wal_settle_drained"],
		"the settle-drained gauge must be exposed as amqp_wal_settle_drained (no _total suffix)")
	require.False(t, names["amqp_wal_settle_drained_total"],
		"a gauge must not carry a _total name; the old name must be gone")
}
