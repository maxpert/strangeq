package server

import (
	"math"

	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/protocol"
)

// txm returns the connection-scoped transaction manager view:
// ForConnection(conn.ID) when the manager supports it, so channel numbers
// (which AMQP scopes per connection) never collide across connections. It
// returns nil when there is no manager, and the shared manager when the
// manager cannot scope (a foreign implementation). Call sites use this
// instead of s.TransactionManager directly.
func (s *Server) txm(conn *protocol.Connection) interfaces.TransactionManager {
	if s.TransactionManager == nil {
		return nil
	}
	if scoper, ok := s.TransactionManager.(interface {
		ForConnection(string) interfaces.TransactionManager
	}); ok {
		return scoper.ForConnection(conn.ID)
	}
	return s.TransactionManager
}

// transactional reports whether channelID on conn is in tx mode, as
// s.txm(conn).IsTransactional(channelID) does. A manager that scopes by
// connection is asked directly, so the publish and settlement paths, which
// ask once per frame, make no connection view to ask it.
func (s *Server) transactional(conn *protocol.Connection, channelID uint16) bool {
	if scoped, ok := s.TransactionManager.(interface {
		ForConnection(string) interfaces.TransactionManager
		IsTransactionalForConnection(string, uint16) bool
	}); ok {
		return scoped.IsTransactionalForConnection(conn.ID, channelID)
	}
	txm := s.txm(conn)
	return txm != nil && txm.IsTransactional(channelID)
}

// txBufferSettlement takes the wire tag(s) NOW (RabbitMQ removes from the
// unacked map at ack time) and registers an undo that re-tracks them on
// rollback/failed commit. Returns known=false if wireTag is not
// outstanding.
//
// A cumulative (multiple=true) call takes EVERY outstanding entry up to the
// wire tag (all consumers plus basic.get deliveries on the channel) and buffers
// ONE single-tag settlement op per entry, mirroring cumulativeSettle, and
// fixing the old "only the highest tag's owner settles" defect.
func (s *Server) txBufferSettlement(conn *protocol.Connection, channel *protocol.Channel, channelID uint16,
	kind interfaces.TransactionOperationType, wireTag uint64, multiple, requeue bool) (known bool, err error) {
	if channel == nil {
		return false, nil
	}

	// 1. Collect the entries (wire tags taken NOW).
	var tags []uint64
	var refs []protocol.WireDeliveryRef
	if multiple {
		if wireTag == 0 {
			wireTag = math.MaxUint64 // mirrors the non-tx cumulative path
		} else {
			// Peek first; an unknown top tag raises 406 BEFORE
			// anything is settled, so a tx cumulative ack with an unknown N does
			// NOT take outstanding entries below it (RabbitMQ collect_acks
			// contract). Peeking then taking is race-free: only the ackProcessor
			// goroutine removes wire-tag entries.
			if _, ok := channel.ResolveWireTag(wireTag); !ok {
				return false, nil
			}
		}
		tags, refs = channel.TakeWireTagEntriesUpTo(wireTag)
		// A cumulative op with zero entries and a real (non-MaxUint64) tag is unknown.
		if len(tags) == 0 && wireTag != math.MaxUint64 {
			return false, nil
		}
	} else {
		ref, ok := channel.TakeWireTag(wireTag)
		if !ok {
			return false, nil
		}
		tags, refs = []uint64{wireTag}, []protocol.WireDeliveryRef{ref}
	}

	// 2. Buffer one settlement op per entry, each with its restore undo
	// (conn-scoped view: the same channel number on another
	// connection is a different transaction).
	txm := s.txm(conn)
	for i := range refs {
		r := refs[i]
		w := tags[i]
		op := &interfaces.TransactionOperation{
			Type:        kind,
			ConsumerTag: r.ConsumerID, // "" routes to the *GetDelivery executor methods
			DeliveryTag: r.MsgID,
			Multiple:    false,
			Requeue:     requeue,
		}
		undo := func() { channel.TrackDelivery(w, r.MsgID, r.ConsumerID, r.IsGet) }
		if u, ok := txm.(interface {
			AddOperationWithUndo(uint16, *interfaces.TransactionOperation, func()) error
		}); ok {
			if aerr := u.AddOperationWithUndo(channelID, op, undo); aerr != nil {
				return true, aerr
			}
		} else if aerr := txm.AddOperation(channelID, op); aerr != nil {
			undo() // best-effort restore when the manager cannot carry undos
			return true, aerr
		}
	}
	return true, nil
}
