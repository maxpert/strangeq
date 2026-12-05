package clusterqueue

import "slices"

const (
	maxDeadLetterPageMessages = 32
	DeadLetterPageBytes       = 2 << 20
)

// CaptureDeadLetterPage fixes a high-water mark for each sweep so continuous
// arrivals cannot starve old retries. The encoder requires a journal capture pin.
func (m *Machine) CaptureDeadLetterPage(after, through uint64) (func() ([]byte, error), int, int) {
	return m.CaptureDeadLetterLanePage(after, through, 0, 1, maxDeadLetterPageMessages)
}

// CaptureDeadLetterLanePage is CaptureDeadLetterPage over only the dead letters
// whose ID is lane modulo lanes, so that several workers can sweep one shard
// without ever sharing an entry, and over at most limit of them (at least one,
// at most a page's maximum). It is a local read and changes no state.
func (m *Machine) CaptureDeadLetterLanePage(after, through, lane, lanes uint64, limit int) (func() ([]byte, error), int, int) {
	lanes = max(lanes, 1)
	limit = min(max(limit, 1), maxDeadLetterPageMessages)
	s := &m.state
	page := DeadLetterPage{Through: through}
	var bodies []Delivery
	wireBytes, logicalBytes := 0, 0
	capture := func(ids []uint64) {
		for _, id := range ids {
			if id > page.Through {
				break
			}
			if id%lanes != lane {
				continue
			}
			entry, ok := s.DeadLetters[id]
			if !ok {
				continue
			}
			size := entry.Message.logicalBodySize()
			if len(bodies) >= limit || len(bodies) != 0 && size > DeadLetterPageBytes-logicalBytes {
				break
			}
			delivery := entry.Message.delivery(0)
			bodies = append(bodies, delivery)
			page.Entries = append(page.Entries, DeadLetterPageEntry{
				DeadLetterTransfer: entry.DeadLetterTransfer, Packed: delivery.Packed, Size: delivery.bodySize(),
				AtLeastOnce: s.Queues[entry.Source] != nil && s.Queues[entry.Source].Spec.deadLetterAtLeastOnce(),
			})
			wireBytes += delivery.bodySize()
			logicalBytes += size
		}
	}
	start, exact := slices.BinarySearch(s.deadLetterIDs, after)
	if exact {
		start++
	}
	capture(s.deadLetterIDs[start:])
	if len(bodies) == 0 {
		page.Through = s.LastDeadLetter
		capture(s.deadLetterIDs)
	}
	st := m.state.stats.deadLetterReads()
	return func() ([]byte, error) {
		var scratch [metaScratchBytes]byte
		meta, err := page.MarshalMsg(scratch[:0])
		if err != nil {
			return nil, err
		}
		frame, err := appendFrame(frameTag, kindDeadLetterPage, 0, meta, wireBytes, nil)
		if err != nil {
			return nil, err
		}
		for _, body := range bodies {
			frame, err = body.appendBody(frame, st)
			if err != nil {
				return nil, err
			}
		}
		return frame, nil
	}, wireBytes, logicalBytes
}

func DecodeDeadLetterPage(frame []byte) (DeadLetterPage, error) {
	kind, flags, meta, body, err := parseFrame(frame, frameTag)
	if err != nil || kind != kindDeadLetterPage || flags != 0 {
		return DeadLetterPage{}, ErrInvalidCommand
	}
	var page DeadLetterPage
	if rest, err := page.UnmarshalMsg(meta); err != nil || len(rest) != 0 {
		return DeadLetterPage{}, ErrInvalidCommand
	}
	var last uint64
	for i := range page.Entries {
		entry := &page.Entries[i]
		if entry.ID <= last || entry.ID > page.Through || entry.Size < 0 || entry.Size > min(len(body), maxMessageBytes) {
			return DeadLetterPage{}, ErrInvalidCommand
		}
		entry.Body, body = body[:entry.Size:entry.Size], body[entry.Size:]
		last = entry.ID
	}
	if len(body) != 0 {
		return DeadLetterPage{}, ErrInvalidCommand
	}
	return page, nil
}
