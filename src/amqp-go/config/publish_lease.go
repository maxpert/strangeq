package config

// DefaultPublishInflightBudgetBytes is the default publish-inflight lease
// budget G in bytes (256 MiB = 4 × 64 MiB).
const DefaultPublishInflightBudgetBytes int64 = 256 << 20

// PublishInflightBudget resolves Network.PublishInflightBudgetBytes to the
// effective publish-inflight lease budget G in bytes:
//
//	 0 → DefaultPublishInflightBudgetBytes (256 MiB)
//	−1 → disabled (the limiter grants everything, allocation-free)
//	>0 → the explicit budget (Validate requires ≥ 1 MiB)
//
// G is never re-tuned after the fact.
func (c *AMQPConfig) PublishInflightBudget() int64 {
	switch v := c.Network.PublishInflightBudgetBytes; {
	case v == 0:
		return DefaultPublishInflightBudgetBytes
	case v < 0:
		return -1
	default:
		return v
	}
}
