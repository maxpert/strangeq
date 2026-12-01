package server

import (
	"errors"

	"github.com/maxpert/amqp-go/broker"
	amqperrors "github.com/maxpert/amqp-go/errors"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/protocol"
)

// brokerErrorReply classifies a broker error into an AMQP channel-error reply.
// ok=false means "not a known semantic error" (caller keeps its existing path).
// central ChannelError mapping MUST delegate broker errors to this
// function rather than duplicating the table.
func brokerErrorReply(err error) (code uint16, text string, ok bool) {
	switch {
	case errors.Is(err, broker.ErrQueueLocked):
		return amqperrors.ResourceLocked, "RESOURCE_LOCKED - " + err.Error(), true
	case errors.Is(err, broker.ErrExchangeInternal), errors.Is(err, errQueueInExclusiveUse):
		return amqperrors.AccessRefused, "ACCESS_REFUSED - " + err.Error(), true
	case errors.Is(err, interfaces.ErrQueueNotFound), errors.Is(err, interfaces.ErrExchangeNotFound):
		return amqperrors.NotFound, "NOT_FOUND - " + err.Error(), true
	case errors.Is(err, broker.ErrInequivalentArgs), errors.Is(err, broker.ErrExchangeTypeMismatch),
		errors.Is(err, broker.ErrInvalidQueueArgument), errors.Is(err, broker.ErrQueueInUse),
		errors.Is(err, broker.ErrQueueNotEmpty), errors.Is(err, broker.ErrExchangeInUse),
		errors.Is(err, broker.ErrInvalidBindingArgument), errors.Is(err, broker.ErrQueueLimitReached),
		errors.Is(err, broker.ErrExchangeLimitReached), errors.Is(err, broker.ErrInvalidQueueProperty):
		return amqperrors.PreconditionFailed, "PRECONDITION_FAILED - " + err.Error(), true
	}
	return 0, "", false
}

// closeChannelWithBrokerError is the ONLY way handlers report a broker
// semantic error. Single close path: it RETURNS typed
// *ChannelError, built from the brokerErrorReply mapping; the
// channelError helper is the one place channel.close is written, and the
// dispatcher sees the typed return (sent=true) and does not resend.
func (s *Server) closeChannelWithBrokerError(conn *protocol.Connection, channelID uint16, err error, classID, methodID uint16) error {
	code, text, ok := brokerErrorReply(err)
	if !ok {
		return err
	}
	return s.channelError(conn, channelID, code, text, classID, methodID)
}

// closeChannelWith reports a channel error that originates in the server (e.g.
// default-exchange 403s). Same single-close-path rule: RETURN the typed *ChannelError, never
// write the close directly.
func (s *Server) closeChannelWith(conn *protocol.Connection, channelID uint16, code uint16, text string, classID, methodID uint16) error {
	return s.channelError(conn, channelID, code, text, classID, methodID)
}
