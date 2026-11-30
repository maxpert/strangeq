package interfaces

import "errors"

// Broker and transaction sentinels shared by the protocol-facing packages.
// They live in interfaces so callers can classify wrapped errors without
// depending on a concrete broker implementation.
var (
	ErrExchangeNotFound     = errors.New("exchange not found")
	ErrQueueNotFound        = errors.New("queue not found")
	ErrConsumerNotFound     = errors.New("consumer not found")
	ErrTransactionNotFound  = errors.New("transaction not found")
	ErrTransactionNotActive = errors.New("transaction is not active")
)
