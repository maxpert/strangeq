package clusterqueue

// HeadLeaseSplits counts the messages whose dictionary header lives in a different journal span
// than their body. It is a read-only diagnostic: a snapshot transfer re-packs refs into new spans, so a
// restored header and its bodies can end up apart. Call it serialized with apply, as Group.ObserveMachine does.
func (m *Machine) HeadLeaseSplits() int {
	splits := 0
	count := func(message messageState) {
		if cold := message.cold; cold != nil && cold.head != nil &&
			(cold.head.start != cold.ref.SpanStart || cold.head.end() != cold.ref.SpanEnd) {
			splits++
		}
	}
	for _, entry := range m.state.DeadLetters {
		count(entry.Message)
	}
	for _, queue := range m.state.Queues {
		for _, message := range queue.Ready {
			count(message)
		}
		_ = queue.tail.each(func(message messageState) error {
			count(message)
			return nil
		})
		for _, session := range queue.Sessions {
			for _, message := range session.Flights {
				count(message)
			}
		}
	}
	return splits
}
