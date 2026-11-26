package clusterraft

import (
	"fmt"
)

const (
	// A body record is version, kind and then raw bytes that hold whole message
	// bodies. Replay skips it; only a snapshot container's body refs point in.
	journalBodyHeader = 2
	// maxJournalBodyRecordBytes is the largest data one record may carry. The
	// install path packs bodies up to 4 MiB, or a single larger body alone.
	maxJournalBodyRecordBytes = 32 << 20
)

func isJournalBodyRecord(body []byte) bool {
	return len(body) >= journalBodyHeader && body[0] == journalGroupVersion && body[1] == journalGroupBody
}

// appendBodyRecord journals raw body bytes for a group and returns the
// absolute span of the data. It returns only once the record is complete, so
// the span can be pinned straight away.
func (n *journalGroupNode) appendBodyRecord(group uint64, data []byte) (journalRetirementRange, error) {
	if len(data) == 0 || len(data) > maxJournalBodyRecordBytes {
		return journalRetirementRange{}, fmt.Errorf("body record of %d bytes: %w", len(data), errJournalTooLarge)
	}
	result, err := n.writer.enqueueEncodedMode(group, journalBodyHeader+len(data), false, false, nil, func(body []byte) error {
		body[0], body[1] = journalGroupVersion, journalGroupBody
		copy(body[journalBodyHeader:], data)
		return nil
	})
	if err != nil {
		return journalRetirementRange{}, err
	}
	completion := <-result
	if completion.err != nil {
		return journalRetirementRange{}, completion.err
	}
	start := completion.location.offset + journalBodyHeader
	span := journalRetirementRange{group: group, start: start, end: start + int64(len(data))}
	if store := n.pinStore(); store != nil {
		store.mu.RLock()
		complete := store.completedEnd >= span.end
		store.mu.RUnlock()
		if !complete {
			return journalRetirementRange{}, fmt.Errorf("%w: body record [%d,%d) is not complete", errJournalCorrupt, span.start, span.end)
		}
	}
	return span, nil
}
