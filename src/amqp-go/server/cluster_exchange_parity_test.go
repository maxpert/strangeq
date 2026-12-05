package server

import (
	"context"
	"testing"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/wirebound/wirelint"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tinylib/msgp/msgp"
)

type shardReadableCluster struct {
	localClusterMachine
}

// QueryEachShard reads the one shard as its leader would after a quorum fence.
func (s *shardReadableCluster) QueryEachShard(_ context.Context, command []byte) ([][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	reply, err := s.machine.Query(command)
	if err != nil {
		return nil, err
	}
	return [][]byte{reply}, nil
}

func (s *shardReadableCluster) SubmitEachShard(ctx context.Context, cmd []byte) ([][]byte, error) {
	raw, err := s.Submit(ctx, "", cmd)
	if err != nil {
		return nil, err
	}
	return [][]byte{raw}, nil
}

func TestClusterExchange_E2E_BindingsAndRouting(t *testing.T) {
	state := &shardReadableCluster{}
	b := NewClusterBroker(state)

	_, err := b.DeclareQueue("q-direct", true, false, false, nil)
	require.NoError(t, err)
	_, err = b.DeclareQueue("q-topic", true, false, false, nil)
	require.NoError(t, err)
	_, err = b.DeclareQueue("q-headers", true, false, false, nil)
	require.NoError(t, err)
	_, err = b.DeclareQueue("q-internal", true, false, false, nil)
	require.NoError(t, err)

	require.NoError(t, b.DeclareExchange("src", "direct", true, false, false, nil))
	require.NoError(t, b.DeclareExchange("mid", "topic", true, false, false, nil))
	require.NoError(t, b.DeclareExchange("dst-int", "fanout", true, false, true, nil))
	require.NoError(t, b.DeclareExchange("hx", "headers", true, false, false, nil))

	require.NoError(t, b.BindQueue("q-direct", "src", "only-src", nil))
	require.NoError(t, b.BindQueue("q-topic", "mid", "orders.*", nil))
	require.NoError(t, b.BindQueue("q-internal", "dst-int", "", nil))
	require.NoError(t, b.BindQueue("q-headers", "hx", "", map[string]interface{}{
		"x-match": "all",
		"env":     "prod",
	}))

	// Bind E2E: src -> mid -> dst-int (internal destination allowed via E2E).
	require.NoError(t, b.BindExchange("mid", "src", "orders.created", nil))
	require.NoError(t, b.BindExchange("dst-int", "mid", "orders.*", nil))
	// Headers E2E: hx -> dst-int.
	require.NoError(t, b.BindExchange("dst-int", "hx", "", map[string]interface{}{
		"x-match": "any",
		"tier":    "gold",
	}))

	// Direct publish to internal exchange is still refused.
	err = b.PublishMessage("dst-int", "", &protocol.Message{Body: []byte("blocked")})
	require.ErrorIs(t, err, broker.ErrExchangeInternal)

	// Publish to src with routing key "orders.created" routes through src -> mid -> {q-topic, dst-int -> q-internal}.
	require.NoError(t, b.PublishMessage("src", "orders.created", &protocol.Message{Body: []byte("e2e-msg")}))

	m1, _, _, err := b.GetMessageForGetOwned("q-topic", true, "r1")
	require.NoError(t, err)
	require.NotNil(t, m1)
	assert.Equal(t, "e2e-msg", string(m1.Body))

	m2, _, _, err := b.GetMessageForGetOwned("q-internal", true, "r2")
	require.NoError(t, err)
	require.NotNil(t, m2)
	assert.Equal(t, "e2e-msg", string(m2.Body))

	// Headers E2E routing.
	require.NoError(t, b.PublishMessage("hx", "", &protocol.Message{
		Body:    []byte("vip"),
		Headers: map[string]interface{}{"tier": "gold"},
	}))
	m3, _, _, err := b.GetMessageForGetOwned("q-internal", true, "r2")
	require.NoError(t, err)
	require.NotNil(t, m3)
	assert.Equal(t, "vip", string(m3.Body))

	// ListBindings includes E2E bindings.
	views, err := b.ListBindings()
	require.NoError(t, err)
	hasE2E := false
	for _, v := range views {
		if v.Source == "src" && v.Destination == "mid" && v.DestinationType == "exchange" && v.RoutingKey == "orders.created" {
			hasE2E = true
		}
	}
	assert.True(t, hasE2E, "ListBindings must include E2E bindings")

	// UnbindExchange stops routing through the removed edge.
	require.NoError(t, b.UnbindExchange("mid", "src", "orders.created"))
	err = b.PublishMessage("src", "orders.created", &protocol.Message{Body: []byte("dropped"), Mandatory: true})
	require.ErrorIs(t, err, broker.ErrNoRoute)

	// Idempotent unbind on missing binding / missing exchange.
	require.NoError(t, b.UnbindExchange("mid", "src", "orders.created"))
	require.NoError(t, b.UnbindExchange("mid", "no-such-src", "k"))
}

func TestClusterExchange_E2E_ValidationAndCycleDetection(t *testing.T) {
	state := &shardReadableCluster{}
	b := NewClusterBroker(state)

	require.NoError(t, b.DeclareExchange("A", "direct", true, false, false, nil))
	require.NoError(t, b.DeclareExchange("B", "direct", true, false, false, nil))
	require.NoError(t, b.DeclareExchange("C", "direct", true, false, false, nil))
	require.NoError(t, b.DeclareExchange("H", "headers", true, false, false, nil))

	// Default exchange cannot be source or destination.
	require.ErrorIs(t, b.BindExchange("A", "", "k", nil), broker.ErrInvalidBindingArgument)
	require.ErrorIs(t, b.BindExchange("", "A", "k", nil), broker.ErrInvalidBindingArgument)

	// Missing source or destination.
	require.ErrorIs(t, b.BindExchange("A", "missing", "k", nil), interfaces.ErrExchangeNotFound)
	require.ErrorIs(t, b.BindExchange("missing", "A", "k", nil), interfaces.ErrExchangeNotFound)

	// Invalid x-match on headers source.
	require.ErrorIs(t, b.BindExchange("A", "H", "", map[string]interface{}{"x-match": "bogus"}), broker.ErrInvalidBindingArgument)

	// Self-binding rejected.
	err := b.BindExchange("A", "A", "k", nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cycle")

	// 2-hop cycle rejected: A -> B, then B -> A.
	require.NoError(t, b.BindExchange("B", "A", "k", nil))
	err = b.BindExchange("A", "B", "k", nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cycle")

	// 3-hop cycle rejected: A -> B -> C, then C -> A.
	require.NoError(t, b.BindExchange("C", "B", "k", nil))
	err = b.BindExchange("A", "C", "k", nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cycle")

	// Diamond deduplicates target queue.
	require.NoError(t, b.DeclareExchange("D", "fanout", true, false, false, nil))
	_, err = b.DeclareQueue("q-diamond", true, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, b.BindExchange("D", "B", "k", nil))
	require.NoError(t, b.BindExchange("D", "C", "k", nil))
	require.NoError(t, b.BindQueue("q-diamond", "D", "", nil))
	require.NoError(t, b.BindExchange("C", "A", "k", nil))

	targets, err := b.route(context.Background(), "A", "k", nil)
	require.NoError(t, err)
	require.Len(t, targets, 1)
	assert.Equal(t, "q-diamond", targets[0].Queue)
}

func TestClusterExchange_E2E_IfUnusedAndSnapshotRestore(t *testing.T) {
	state := &shardReadableCluster{}
	b := NewClusterBroker(state)

	require.NoError(t, b.DeclareExchange("src", "direct", true, false, false, nil))
	require.NoError(t, b.DeclareExchange("dst", "direct", true, false, false, nil))
	require.NoError(t, b.BindExchange("dst", "src", "k", nil))

	// src has an E2E binding, so if-unused must refuse.
	require.ErrorIs(t, b.DeleteExchange("src", true), broker.ErrExchangeInUse)

	// Snapshot and restore preserves E2E bindings.
	snapshot := captureShardSnapshot(t, &state.machine)
	restored := &shardReadableCluster{}
	require.NoError(t, restored.machine.Restore(snapshot))
	rb := NewClusterBroker(restored)
	require.ErrorIs(t, rb.DeleteExchange("src", true), broker.ErrExchangeInUse)

	// Deleting dst prunes incoming E2E binding on src so DeleteExchange(src, true) succeeds.
	require.NoError(t, rb.DeleteExchange("dst", false))
	require.NoError(t, rb.DeleteExchange("src", true))
}

func TestClusterExchange_AlternateExchange(t *testing.T) {
	state := &shardReadableCluster{}
	b := NewClusterBroker(state)

	_, err := b.DeclareQueue("q-main", true, false, false, nil)
	require.NoError(t, err)
	_, err = b.DeclareQueue("q-alt", true, false, false, nil)
	require.NoError(t, err)

	require.NoError(t, b.DeclareExchange("ae", "fanout", true, false, true, nil))
	require.NoError(t, b.BindQueue("q-alt", "ae", "", nil))

	require.NoError(t, b.DeclareExchange("main", "direct", true, false, false, map[string]interface{}{
		"alternate-exchange": "ae",
	}))
	require.NoError(t, b.BindQueue("q-main", "main", "good", nil))

	// Redeclare equivalence checks for alternate-exchange.
	err = b.DeclareExchange("main", "direct", true, false, false, map[string]interface{}{
		"alternate-exchange": "other-ae",
	})
	require.ErrorIs(t, err, broker.ErrInequivalentArgs)
	err = b.DeclareExchange("main", "direct", true, false, false, nil)
	require.ErrorIs(t, err, broker.ErrInequivalentArgs)
	// Matching alternate-exchange with extra unlisted args succeeds.
	require.NoError(t, b.DeclareExchange("main", "direct", true, false, false, map[string]interface{}{
		"alternate-exchange": "ae",
		"x-custom":           "ignored",
	}))

	// Persisted in GetExchanges.
	exs := b.GetExchanges()
	require.Contains(t, exs, "main")
	assert.Equal(t, "ae", exs["main"].Arguments["alternate-exchange"])

	// Routable message goes only to primary queue.
	require.NoError(t, b.PublishMessage("main", "good", &protocol.Message{Body: []byte("routed")}))
	mMain, _, _, err := b.GetMessageForGetOwned("q-main", true, "r1")
	require.NoError(t, err)
	require.NotNil(t, mMain)
	assert.Equal(t, "routed", string(mMain.Body))
	mAlt, _, _, err := b.GetMessageForGetOwned("q-alt", true, "r2")
	require.NoError(t, err)
	assert.Nil(t, mAlt)

	// Unroutable message falls back to alternate-exchange (even when internal).
	require.NoError(t, b.PublishMessage("main", "bad", &protocol.Message{Body: []byte("fallback"), Mandatory: true}))
	mAlt, _, _, err = b.GetMessageForGetOwned("q-alt", true, "r2")
	require.NoError(t, err)
	require.NotNil(t, mAlt)
	assert.Equal(t, "fallback", string(mAlt.Body))

	// Cycle in alternate-exchange terminates cleanly without looping.
	require.NoError(t, b.DeclareExchange("ae-cycle-1", "direct", false, false, false, map[string]interface{}{
		"alternate-exchange": "ae-cycle-2",
	}))
	require.NoError(t, b.DeclareExchange("ae-cycle-2", "direct", false, false, false, map[string]interface{}{
		"alternate-exchange": "ae-cycle-1",
	}))
	err = b.PublishMessage("ae-cycle-1", "nope", &protocol.Message{Body: []byte("loop"), Mandatory: true})
	require.ErrorIs(t, err, broker.ErrNoRoute)

	// Missing alternate-exchange yields no route instead of 404.
	require.NoError(t, b.DeclareExchange("ae-missing", "direct", false, false, false, map[string]interface{}{
		"alternate-exchange": "does-not-exist",
	}))
	require.NoError(t, b.PublishMessage("ae-missing", "nope", &protocol.Message{Body: []byte("drop")}))
	err = b.PublishMessage("ae-missing", "nope", &protocol.Message{Body: []byte("drop"), Mandatory: true})
	require.ErrorIs(t, err, broker.ErrNoRoute)
}

func TestClusterExchange_AutoDelete(t *testing.T) {
	state := &shardReadableCluster{}
	b := NewClusterBroker(state)

	_, err := b.DeclareQueue("q1", true, false, false, nil)
	require.NoError(t, err)
	_, err = b.DeclareQueue("q2", true, false, false, nil)
	require.NoError(t, err)

	require.NoError(t, b.DeclareExchange("adx", "direct", false, true, false, nil))
	// Redeclare with different autoDelete fails equivalence.
	require.ErrorIs(t, b.DeclareExchange("adx", "direct", false, false, false, nil), broker.ErrInequivalentArgs)

	// GetExchanges reflects AutoDelete.
	assert.True(t, b.GetExchanges()["adx"].AutoDelete)

	// No-op unbind on an unused auto-delete exchange must NOT delete it.
	require.NoError(t, b.UnbindQueue("q1", "adx", "never-bound"))
	require.NoError(t, b.ExchangeDeclarePassive("adx"))

	// Bind two queues; removing one leaves adx alive, removing last deletes adx.
	require.NoError(t, b.BindQueue("q1", "adx", "k1", nil))
	require.NoError(t, b.BindQueue("q2", "adx", "k2", nil))
	require.NoError(t, b.UnbindQueue("q1", "adx", "k1"))
	require.NoError(t, b.ExchangeDeclarePassive("adx"))

	require.NoError(t, b.UnbindQueue("q2", "adx", "k2"))
	require.ErrorIs(t, b.ExchangeDeclarePassive("adx"), interfaces.ErrExchangeNotFound)

	// Auto-delete exchange cascade across E2E chain on destination exchange delete:
	// ad-src (autoDelete) -> ad-mid (autoDelete) -> dst (normal).
	require.NoError(t, b.DeclareExchange("ad-src", "direct", false, true, false, nil))
	require.NoError(t, b.DeclareExchange("ad-mid", "direct", false, true, false, nil))
	require.NoError(t, b.DeclareExchange("dst", "direct", false, false, false, nil))
	require.NoError(t, b.BindExchange("ad-mid", "ad-src", "k", nil))
	require.NoError(t, b.BindExchange("dst", "ad-mid", "k", nil))

	require.NoError(t, b.DeleteExchange("dst", false))
	require.ErrorIs(t, b.ExchangeDeclarePassive("ad-mid"), interfaces.ErrExchangeNotFound)
	require.ErrorIs(t, b.ExchangeDeclarePassive("ad-src"), interfaces.ErrExchangeNotFound)

	// Auto-delete triggered by UnbindExchange of last E2E binding.
	require.NoError(t, b.DeclareExchange("ad-e2e", "direct", false, true, false, nil))
	require.NoError(t, b.DeclareExchange("perm", "direct", false, false, false, nil))
	require.NoError(t, b.BindExchange("perm", "ad-e2e", "k", nil))
	require.NoError(t, b.UnbindExchange("perm", "ad-e2e", "k"))
	require.ErrorIs(t, b.ExchangeDeclarePassive("ad-e2e"), interfaces.ErrExchangeNotFound)
}

func TestClusterExchange_WireBoundsIncludeExchangeBindings(t *testing.T) {
	wirelint.OnePerLine(t, "cluster_exchange_wire.go")
	wirelint.HeadersBounded(t, "cluster_exchange_wire_gen.go", "Bindings", "ExchangeBindings", "Prune", "Exchanges")

	// Refuse huge array count on ExchangeBindings ("e") without huge allocation.
	array32 := []byte{0xdd, 0xff, 0xff, 0xff, 0xff}
	payload := append(append(msgp.AppendMapHeader(nil, 1), msgp.AppendString(nil, "e")...), array32...)
	var ex clusterExchange
	_, err := ex.UnmarshalMsg(payload)
	require.Error(t, err)
}
