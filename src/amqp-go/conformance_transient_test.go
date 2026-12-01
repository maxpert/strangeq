//go:build conformance

package main

import (
	"errors"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// ----------------------------------------------------------------------------
// Deprecated feature transient_nonexcl_queues (denied_by_default since
// RabbitMQ 4.3.0, release-notes/4.3.0.md "Deprecated Features are Now Disabled
// by Default"). rabbit_amqqueue.erl declare/7 refuses a NEW queue that is
// neither durable nor exclusive with internal_error, a 541 connection close
// (rabbit_binary_generator.erl caps the reply text at 255 characters).
// Captured against rabbitmq:4.4.0, stock image, no config.
// ----------------------------------------------------------------------------

const lockedRMQTransientNonexclText = "INTERNAL_ERROR - Feature `transient_nonexcl_queues` is deprecated.\n" +
	"By default, this feature is not permitted anymore.\n" +
	"The feature will be removed from a future major RabbitMQ version, regardless of the configuration; actual version to be determined.\n" +
	"To..."

func requireTransientNonexclRefused(t *testing.T, conn *amqp.Connection, err error) {
	t.Helper()
	var amqpErr *amqp.Error
	require.True(t, errors.As(err, &amqpErr), "want an AMQP error, got %v", err)
	require.Equal(t, amqp.InternalError, amqpErr.Code, "reply code")
	require.Equal(t, lockedRMQTransientNonexclText, amqpErr.Reason, "reply text")
	require.Eventually(t, conn.IsClosed, 5*time.Second, 10*time.Millisecond, "541 closes the connection")
}

func TestConformance_TransientNonexclDeclareRefused(t *testing.T) {
	b := newConfBroker(t)
	defer b.cleanup()
	cases := []struct {
		label      string
		name       string
		autoDelete bool
	}{
		{"named", uniqueName("tnx.named"), false},
		{"auto-delete", uniqueName("tnx.ad"), true},
		{"server-named", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.label, func(t *testing.T) {
			conn, ch := b.dial(t)
			_, err := ch.QueueDeclare(tc.name, false, tc.autoDelete, false, false, nil)
			requireTransientNonexclRefused(t, conn, err)
			if tc.name != "" {
				_, probe := b.dial(t)
				_, err := probe.QueueDeclarePassive(tc.name, false, false, false, false, nil)
				var amqpErr *amqp.Error
				require.True(t, errors.As(err, &amqpErr), "the refused queue must not exist")
				require.Equal(t, amqp.NotFound, amqpErr.Code)
			}
		})
	}
}

func TestConformance_TransientNonexclDurableOrExclusiveAllowed(t *testing.T) {
	b := newConfBroker(t)
	defer b.cleanup()
	_, ch := b.dial(t)
	declareDurable(t, ch, uniqueName("tnx.durable"), nil)
	_, err := ch.QueueDeclare(uniqueName("tnx.excl"), false, false, true, false, nil)
	require.NoError(t, err, "a transient exclusive queue is allowed")
	q, err := ch.QueueDeclare("", false, true, true, false, nil)
	require.NoError(t, err, "a server-named exclusive auto-delete queue is allowed")
	require.NotEmpty(t, q.Name)
}

// An existing queue is checked for equivalence, never for the deprecation:
// a transient redeclare of a durable queue is 406 on the channel, and the
// connection survives.
func TestConformance_TransientNonexclRedeclareExistingDurableIs406(t *testing.T) {
	b := newConfBroker(t)
	defer b.cleanup()
	conn, ch := b.dial(t)
	name := uniqueName("tnx.existing")
	declareDurable(t, ch, name, nil)
	_, ch2 := b.dial(t)
	_, err := ch2.QueueDeclare(name, false, false, false, false, nil)
	var amqpErr *amqp.Error
	require.True(t, errors.As(err, &amqpErr), "want an AMQP error, got %v", err)
	require.Equal(t, amqp.PreconditionFailed, amqpErr.Code)
	require.Contains(t, amqpErr.Reason, "inequivalent arg 'durable'")
	require.False(t, conn.IsClosed())
}
