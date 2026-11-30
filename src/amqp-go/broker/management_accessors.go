package broker

// This file holds the shared management view types and the entity-observer
// interface implemented by the broker layer.

// QueueMessageCounts is the instantaneous depth of one queue. Zero-valued with
// Known==false for an unknown queue.
type QueueMessageCounts struct {
	Ready   int64 // waiting: published/requeued, available for delivery
	Unacked int64 // inflight: delivered, not yet settled (ack/nack/reject)
	Total   int64 // Ready + Unacked (RabbitMQ `messages`)
	Known   bool  // false => the queue has no live state in this process
}

// ConsumerView is the management view of one live consumer. ID is the
// broker-internal identity; it must not be serialised. ChannelID/ConnectionID
// are the channel and connection linkage values; they are null for consumers
// registered without a channel.
type ConsumerView struct {
	ID            string `json:"-"` // broker-internal consumer key (never serialised)
	Tag           string // client-visible; NOT unique broker-wide
	Queue         string
	NoAck         bool
	Exclusive     bool
	Args          map[string]interface{} // raw AMQP field table
	PrefetchCount uint16

	HasChannel   bool   // false => Consumer.Channel was nil at registration
	ChannelID    uint16 // owning channel number
	ConnectionID string // owning connection id ("" when HasChannel==false)

	Unacked  int64 // 0 when the consumer's unacked set is unknown (see AckKnown)
	AckKnown bool  // false => Unacked is unknown; emit JSON null, never 0
}

// EntityObserver is notified after every queue/exchange/consumer/binding
// registration or removal. kind is "queue", "exchange", "consumer", or
// "binding"; delta is +1 or -1. The call is made outside any broker lock, on
// the mutating goroutine, after the registry has changed.
type EntityObserver interface {
	OnBrokerEntityChange(kind string, delta int64)
}
