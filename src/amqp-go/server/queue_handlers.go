package server

import (
	"errors"
	"fmt"

	"github.com/maxpert/amqp-go/broker"
	amqperrors "github.com/maxpert/amqp-go/errors"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/protocol"
	"go.uber.org/zap"
)

// resolveQueueName resolves an empty queue name to the channel's "current
// queue" (the last queue declared on the channel), per AMQP 0.9.1 spec
// "queue-known" rule. Returns the resolved name, or errNoCurrentQueue if the
// name is empty and no queue was previously declared on the channel; the
// dispatcher maps errNoCurrentQueue to 404 NOT_FOUND (classify in
// amqp_errors.go), matching RabbitMQ's expand_queue_name_shortcut; the
// AMQP-XML "502" for this case is a hard code and would kill the connection.
func resolveQueueName(conn *protocol.Connection, channelID uint16, queueName string) (string, error) {
	if queueName != "" {
		return queueName, nil
	}
	// Empty name: resolve to the channel's current queue
	if val, exists := conn.Channels.Load(channelID); exists {
		ch := val.(*protocol.Channel)
		ch.Mutex.RLock()
		current := ch.CurrentQueue
		ch.Mutex.RUnlock()
		if current != "" {
			return current, nil
		}
	}
	return "", fmt.Errorf("%w: channel %d", errNoCurrentQueue, channelID)
}

// resolveBinding applies RabbitMQ's expand_shortcuts to queue.bind and
// queue.unbind: an empty queue is the channel's current queue, and when the
// queue was empty an empty routing key is that queue's name as well
// (rabbit_channel expand_routing_key_shortcut).
func resolveBinding(conn *protocol.Connection, channelID uint16, queueName, routingKey string) (string, string, error) {
	resolved, err := resolveQueueName(conn, channelID, queueName)
	if err != nil {
		return "", "", err
	}
	if queueName == "" && routingKey == "" {
		routingKey = resolved
	}
	return resolved, routingKey, nil
}

// processQueueMethod handles queue-related methods
func (s *Server) processQueueMethod(conn *protocol.Connection, channelID uint16, methodID uint16, payload []byte) error {
	switch methodID {
	case protocol.QueueDeclare: // Method ID 10 for queue class
		return s.handleQueueDeclare(conn, channelID, payload)
	case protocol.QueueBind: // Method ID 20 for queue class
		return s.handleQueueBind(conn, channelID, payload)
	case protocol.QueueUnbind: // Method ID 50 for queue class
		return s.handleQueueUnbind(conn, channelID, payload)
	case protocol.QueuePurge: // Method ID 30 for queue class
		return s.handleQueuePurge(conn, channelID, payload)
	case protocol.QueueDelete: // Method ID 40 for queue class
		return s.handleQueueDelete(conn, channelID, payload)
	default:
		s.Log.Warn("Unknown queue method ID",
			zap.Uint16("method_id", methodID),
			zap.Uint16("channel_id", channelID),
			zap.String("connection_id", conn.ID))
		return s.connectionError(conn, amqperrors.FrameError,
			fmt.Sprintf("FRAME_ERROR - unknown method 50.%d", methodID), 50, methodID)
	}
}

// handleQueueDeclare handles the queue.declare method
func (s *Server) handleQueueDeclare(conn *protocol.Connection, channelID uint16, payload []byte) error {
	// Deserialize the queue.declare method
	declareMethod := &protocol.QueueDeclareMethod{}
	err := declareMethod.Deserialize(payload)
	if err != nil {
		s.Log.Error("Failed to deserialize queue.declare",
			zap.Error(err),
			zap.String("connection_id", conn.ID),
			zap.Uint16("channel_id", channelID))
		return s.malformed(conn, err, 50, 10)
	}

	// Passive declare is a strictly read-only path; it never
	// generates a name, never resolves the empty-name shortcut, never
	// creates anything, and never runs redeclare equivalence.
	if declareMethod.Passive {
		return s.handleQueueDeclarePassive(conn, channelID, declareMethod)
	}

	// AMQP 0.9.1 spec "reserved" rule (on-failure: access-refused 403):
	// Queue names starting with "amq." are reserved. The client MAY declare
	// a queue starting with "amq." if the passive option is set, or the
	// queue already exists. This check only applies to client-provided names,
	// not server-generated names (amq.gen.*).
	if !declareMethod.Passive && isReservedName(declareMethod.Queue) {
		return s.authzChannelError(conn, channelID,
			fmt.Errorf("queue name %q is reserved (spec: amq. prefix)", declareMethod.Queue),
			50, 10)
	}

	// AMQP 0.9.1 spec "default-name" rule: if queue name is empty, the server
	// MUST create a new queue with a unique generated name.
	queueName := declareMethod.Queue
	if queueName == "" {
		if err := serverNamedQueueTypeError(declareMethod.Arguments); err != nil {
			return s.closeChannelWithBrokerError(conn, channelID, err, 50, 10)
		}
		queueName = protocol.GenerateQueueName()
	}

	s.Log.Debug("Queue declared",
		zap.String("queue", queueName),
		zap.Bool("durable", declareMethod.Durable),
		zap.Bool("auto_delete", declareMethod.AutoDelete),
		zap.Bool("exclusive", declareMethod.Exclusive))

	// Authorization check: queue.declare requires configure permission on queue
	if err := s.authorize(conn, channelID, interfaces.Operation{
		Action:       interfaces.ActionConfigure,
		ResourceType: interfaces.ResourceQueue,
		Resource:     queueName,
		VHost:        conn.Vhost,
	}); err != nil {
		return s.authzChannelError(conn, channelID, err, 50, 10)
	}

	// Call the broker to declare the queue
	var queue *protocol.Queue
	var msgCount, consumerCount uint32
	if distributed, ok := s.Broker.(*ClusterBroker); ok {
		queue, msgCount, consumerCount, err = distributed.declareQueue(queueName, declareMethod.Durable, declareMethod.AutoDelete, declareMethod.Exclusive, declareMethod.Arguments, declareMethod.ArgumentOrder, conn.ID)
	} else {
		queue, err = s.Broker.DeclareQueue(queueName, declareMethod.Durable, declareMethod.AutoDelete, declareMethod.Exclusive, declareMethod.Arguments)
	}

	if errors.Is(err, broker.ErrTransientNonexclQueuesDenied) {
		// RabbitMQ: {protocol_error, internal_error, ...} from
		// rabbit_amqqueue:declare/7 closes the connection with 541.
		return s.connectionError(conn, amqperrors.InternalError, RMQReplyText("INTERNAL_ERROR", err.Error()), 50, 10)
	}
	if err != nil {
		// Every known broker semantic error (invalid-argument 406,
		// inequivalent-args 406, queue-locked 405, queue-limit 406, ...) is a
		// channel-level soft error through the shared mapping; the connection
		// stays alive. Unknown errors keep the log-and-return path.
		if _, _, ok := brokerErrorReply(err); ok {
			return s.closeChannelWithBrokerError(conn, channelID, err, 50, 10)
		}
		s.Log.Error("Failed to declare queue",
			zap.Error(err),
			zap.String("queue", queueName))
		return err
	}

	if val, exists := conn.Channels.Load(channelID); exists {
		ch := val.(*protocol.Channel)
		ch.Mutex.Lock()
		ch.CurrentQueue = queue.Name
		ch.Mutex.Unlock()
	}

	if s.MetricsCollector != nil {
		s.MetricsCollector.RecordQueueDeclared()
	}

	if declareMethod.NoWait {
		return nil
	}

	return s.sendQueueDeclareOK(conn, channelID, queue.Name, msgCount, consumerCount)
}

// handleQueueDeclarePassive implements a strictly read-only
// queue.declare. It never generates a server name and never resolves the
// empty-name "queue-known" shortcut (queue.declare is not in RabbitMQ's
// expand_shortcuts), so an empty name is a plain 404 for queue ”. Flags and
// arguments in the frame are IGNORED: the passive clause never calls
// assert_equivalence, so a passive declare matching an existing queue with
// different flags/args still returns declare-ok with the real counts.
func (s *Server) handleQueueDeclarePassive(conn *protocol.Connection, channelID uint16, declareMethod *protocol.QueueDeclareMethod) error {
	// 1. No name generation, no resolveQueueName.
	name := declareMethod.Queue

	// 2. Authorization: same configure check as the active path (changing the
	// required permission class is the authz owner's call).
	if err := s.authorize(conn, channelID, interfaces.Operation{
		Action:       interfaces.ActionConfigure,
		ResourceType: interfaces.ResourceQueue,
		Resource:     name,
		VHost:        conn.Vhost,
	}); err != nil {
		return s.authzChannelError(conn, channelID, err, 50, 10)
	}

	// 3. Read-only lookup through the cluster broker; a custom broker
	// falls back to GetQueues().
	var queue *protocol.Queue
	var err error
	var msgCount, consumerCount uint32
	if distributed, ok := s.Broker.(*ClusterBroker); ok {
		queue, msgCount, consumerCount, err = distributed.QueueDeclarePassiveWithOwner(name, conn.ID)
	} else {
		queue = s.Broker.GetQueues()[name]
		if queue == nil {
			err = broker.QueueNotFoundError(name)
		}
	}
	if err != nil {
		return s.closeChannelWithBrokerError(conn, channelID, err, 50, 10)
	}

	// 4. Track the channel's current queue exactly as the active path does.
	if val, exists := conn.Channels.Load(channelID); exists {
		ch := val.(*protocol.Channel)
		ch.Mutex.Lock()
		ch.CurrentQueue = queue.Name
		ch.Mutex.Unlock()
	}

	// 5. Nothing was declared: no RecordQueueDeclared metric.
	if declareMethod.NoWait {
		return nil
	}

	// 6. Declare-ok carries the real ready/consumer counts.
	return s.sendQueueDeclareOK(conn, channelID, queue.Name, msgCount, consumerCount)
}

// handleQueueBind handles the queue.bind method
func (s *Server) handleQueueBind(conn *protocol.Connection, channelID uint16, payload []byte) error {
	// Deserialize the queue.bind method
	bindMethod := &protocol.QueueBindMethod{}
	err := bindMethod.Deserialize(payload)
	if err != nil {
		s.Log.Error("Failed to deserialize queue.bind",
			zap.Error(err),
			zap.String("connection_id", conn.ID),
			zap.Uint16("channel_id", channelID))
		return s.malformed(conn, err, 50, 20)
	}

	queueName, routingKey, err := resolveBinding(conn, channelID, bindMethod.Queue, bindMethod.RoutingKey)
	if err != nil {
		return err
	}

	s.Log.Debug("Queue bound",
		zap.String("queue", queueName),
		zap.String("exchange", bindMethod.Exchange),
		zap.String("routing_key", routingKey))

	// Authorization check: queue.bind requires write on queue AND read on exchange
	if err := s.authorize(conn, channelID, interfaces.Operation{
		Action:       interfaces.ActionWrite,
		ResourceType: interfaces.ResourceQueue,
		Resource:     queueName,
		VHost:        conn.Vhost,
	}); err != nil {
		return s.authzChannelError(conn, channelID, err, 50, 20)
	}
	if err := s.authorize(conn, channelID, interfaces.Operation{
		Action:       interfaces.ActionRead,
		ResourceType: interfaces.ResourceExchange,
		Resource:     bindMethod.Exchange,
		VHost:        conn.Vhost,
	}); err != nil {
		return s.authzChannelError(conn, channelID, err, 50, 20)
	}

	// Call the broker to bind the queue
	err = s.Broker.BindQueue(
		queueName,
		bindMethod.Exchange,
		routingKey,
		bindMethod.Arguments,
	)

	if err != nil {
		s.Log.Error("Failed to bind queue",
			zap.Error(err),
			zap.String("queue", queueName),
			zap.String("exchange", bindMethod.Exchange))
		return err
	}

	if bindMethod.NoWait {
		return nil
	}
	return s.sendQueueBindOK(conn, channelID)
}

// handleQueueUnbind handles the queue.unbind method (50.50).
func (s *Server) handleQueueUnbind(conn *protocol.Connection, channelID uint16, payload []byte) error {
	unbindMethod := &protocol.QueueUnbindMethod{}
	err := unbindMethod.Deserialize(payload)
	if err != nil {
		s.Log.Error("Failed to deserialize queue.unbind",
			zap.Error(err),
			zap.String("connection_id", conn.ID),
			zap.Uint16("channel_id", channelID))
		return s.malformed(conn, err, 50, 50)
	}

	queueName, routingKey, err := resolveBinding(conn, channelID, unbindMethod.Queue, unbindMethod.RoutingKey)
	if err != nil {
		return err
	}

	s.Log.Debug("Queue unbound",
		zap.String("queue", queueName),
		zap.String("exchange", unbindMethod.Exchange),
		zap.String("routing_key", routingKey))

	// Authorization check: queue.unbind requires write on queue AND read on exchange
	if err := s.authorize(conn, channelID, interfaces.Operation{
		Action:       interfaces.ActionWrite,
		ResourceType: interfaces.ResourceQueue,
		Resource:     queueName,
		VHost:        conn.Vhost,
	}); err != nil {
		return s.authzChannelError(conn, channelID, err, 50, 50)
	}
	if err := s.authorize(conn, channelID, interfaces.Operation{
		Action:       interfaces.ActionRead,
		ResourceType: interfaces.ResourceExchange,
		Resource:     unbindMethod.Exchange,
		VHost:        conn.Vhost,
	}); err != nil {
		return s.authzChannelError(conn, channelID, err, 50, 50)
	}

	// AMQP 0-9-1 binding identity includes the arguments table: only the
	// binding whose arguments match may be removed. Any broker that
	// implements argument-aware unbind gets it (custom brokers included);
	// the rest fall back to the triple-only UnbindQueue.
	if ub, ok := s.Broker.(interface {
		UnbindQueueWithArguments(queue, exchange, key string, args map[string]interface{}) error
	}); ok {
		err = ub.UnbindQueueWithArguments(queueName, unbindMethod.Exchange, routingKey, unbindMethod.Arguments)
	} else {
		err = s.Broker.UnbindQueue(queueName, unbindMethod.Exchange, routingKey)
	}

	if err != nil {
		s.Log.Error("Failed to unbind queue",
			zap.Error(err),
			zap.String("queue", queueName),
			zap.String("exchange", unbindMethod.Exchange))
		return err
	}

	// Send queue.unbind-ok response
	return s.sendQueueUnbindOK(conn, channelID)
}

// handleQueuePurge handles the queue.purge method
func (s *Server) handleQueuePurge(conn *protocol.Connection, channelID uint16, payload []byte) error {
	purgeMethod := &protocol.QueuePurgeMethod{}
	err := purgeMethod.Deserialize(payload)
	if err != nil {
		s.Log.Error("Failed to deserialize queue.purge",
			zap.Error(err),
			zap.String("connection_id", conn.ID),
			zap.Uint16("channel_id", channelID))
		return s.malformed(conn, err, 50, 30)
	}

	queueName, err := resolveQueueName(conn, channelID, purgeMethod.Queue)
	if err != nil {
		return err
	}

	s.Log.Debug("Queue purge requested",
		zap.String("queue", queueName))

	if err := s.authorize(conn, channelID, interfaces.Operation{
		Action:       interfaces.ActionWrite,
		ResourceType: interfaces.ResourceQueue,
		Resource:     queueName,
		VHost:        conn.Vhost,
	}); err != nil {
		return s.authzChannelError(conn, channelID, err, 50, 30)
	}

	var count int
	if distributed, ok := s.Broker.(*ClusterBroker); ok {
		count, err = distributed.PurgeQueueWithOwner(queueName, conn.ID)
	} else {
		count, err = s.Broker.PurgeQueue(queueName)
	}
	if err != nil {
		// A purge of a nonexistent queue is 404 via the shared
		// mapping (the broker's closed-state path).
		if _, _, ok := brokerErrorReply(err); ok {
			return s.closeChannelWithBrokerError(conn, channelID, err, 50, 30)
		}
		s.Log.Error("Failed to purge queue",
			zap.Error(err),
			zap.String("queue", queueName))
		return err
	}

	if !purgeMethod.NoWait {
		return s.sendQueuePurgeOK(conn, channelID, uint32(count))
	}

	return nil
}

// handleQueueDelete handles the queue.delete method
func (s *Server) handleQueueDelete(conn *protocol.Connection, channelID uint16, payload []byte) error {
	// Deserialize the queue.delete method
	deleteMethod := &protocol.QueueDeleteMethod{}
	err := deleteMethod.Deserialize(payload)
	if err != nil {
		s.Log.Error("Failed to deserialize queue.delete",
			zap.Error(err),
			zap.String("connection_id", conn.ID),
			zap.Uint16("channel_id", channelID))
		return s.malformed(conn, err, 50, 40)
	}

	// AMQP 0.9.1 spec "queue-known" rule: resolve empty queue name to the
	// channel's current queue (last declared queue).
	queueName, err := resolveQueueName(conn, channelID, deleteMethod.Queue)
	if err != nil {
		return err
	}

	s.Log.Debug("Queue deleted",
		zap.String("queue", queueName),
		zap.Bool("if_unused", deleteMethod.IfUnused),
		zap.Bool("if_empty", deleteMethod.IfEmpty))

	// Authorization check: queue.delete requires configure permission on queue
	if err := s.authorize(conn, channelID, interfaces.Operation{
		Action:       interfaces.ActionConfigure,
		ResourceType: interfaces.ResourceQueue,
		Resource:     queueName,
		VHost:        conn.Vhost,
	}); err != nil {
		return s.authzChannelError(conn, channelID, err, 50, 40)
	}

	var count int
	if distributed, ok := s.Broker.(*ClusterBroker); ok {
		count, err = distributed.DeleteQueueWithOwner(queueName, deleteMethod.IfUnused, deleteMethod.IfEmpty, conn.ID)
	} else {
		count, err = s.Broker.DeleteQueue(queueName, deleteMethod.IfUnused, deleteMethod.IfEmpty)
	}
	if err != nil {
		// If-unused/if-empty refusals are 406 channel errors
		// the connection stays alive.
		if _, _, ok := brokerErrorReply(err); ok {
			return s.closeChannelWithBrokerError(conn, channelID, err, 50, 40)
		}
		s.Log.Error("Failed to delete queue",
			zap.Error(err),
			zap.String("queue", queueName))
		return err
	}

	if val, exists := conn.Channels.Load(channelID); exists {
		ch := val.(*protocol.Channel)
		ch.Mutex.Lock()
		if ch.CurrentQueue == queueName {
			ch.CurrentQueue = ""
		}
		ch.Mutex.Unlock()
	}

	if s.MetricsCollector != nil {
		s.MetricsCollector.RecordQueueDeleted()
	}

	if deleteMethod.NoWait {
		return nil
	}

	return s.sendQueueDeleteOK(conn, channelID, uint32(count))
}

// notifyConsumersCancelled removes every consumer that was attached to a
// just-deleted queue and sends a server-initiated basic.cancel to each whose
// client advertised consumer_cancel_notify.
//
// The consumers are addressed by broker-internal identity, and the scan
// compares Consumer.ID, NOT the map key. A bare wire tag does not identify a
// consumer across the server: AMQP 0-9-1 scopes it per channel, so a tag-keyed
// scan cancels whichever channel it reaches first and can close a live consumer
// belonging to an unrelated connection. Once the identity is matched, the
// basic.cancel carries that consumer's own wire tag, which is the only name its
// client knows it by.
func (s *Server) notifyConsumersCancelled(consumerIDs []string) {
	s.Mutex.RLock()
	connections := make([]*protocol.Connection, 0, len(s.Connections))
	for _, conn := range s.Connections {
		connections = append(connections, conn)
	}
	s.Mutex.RUnlock()

	for _, consumerID := range consumerIDs {
		for _, conn := range connections {
			if conn.Closed.Load() {
				continue
			}
			var foundChannel *protocol.Channel
			var foundTag string
			conn.Channels.Range(func(key, value interface{}) bool {
				ch := value.(*protocol.Channel)
				ch.Mutex.Lock()
				for tag, consumer := range ch.Consumers {
					if consumer.ID != consumerID {
						continue
					}
					foundChannel = ch
					foundTag = tag
					close(consumer.Cancel)
					delete(ch.Consumers, tag)
					break
				}
				ch.Mutex.Unlock()
				return foundChannel == nil
			})
			if foundChannel != nil {
				s.fenceDeliveries(conn)
				// RabbitMQ tells only a client that advertised
				// consumer_cancel_notify (rabbit_channel.erl cancel_consumer/3).
				if conn.ClientSupportsConsumerCancelNotify() {
					if err := s.sendBasicCancel(conn, foundChannel.ID, foundTag); err != nil {
						s.Log.Warn("Failed to send basic.cancel to consumer",
							zap.String("consumer_tag", foundTag),
							zap.String("consumer_id", consumerID),
							zap.String("connection_id", conn.ID),
							zap.Error(err))
					}
				}
				break
			}
		}
	}
}
