package protocol

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// queue.declare keeps the arguments' table order: RabbitMQ refuses the first
// argument of another queue type in that order (rabbit_amqqueue.erl
// check_arguments_key/4).
func TestQueueDeclareKeepsArgumentOrder(t *testing.T) {
	entry := func(key string, value byte) []byte { return append(append([]byte{byte(len(key))}, key...), 't', value) }
	table := append(entry("x-zeta", 1), entry("x-alpha", 0)...)
	payload := append([]byte{0, 0, 1, 'q', 0}, 0, 0, 0, byte(len(table)))
	payload = append(payload, table...)
	var m QueueDeclareMethod
	require.NoError(t, m.Deserialize(payload))
	require.Equal(t, []string{"x-zeta", "x-alpha"}, m.ArgumentOrder)
	require.Equal(t, map[string]interface{}{"x-zeta": true, "x-alpha": false}, m.Arguments)
}
