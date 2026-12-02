package clustermqtt

import (
	"cmp"
	"fmt"
	"slices"
)

// snapshotVersion 2 adds the ephemeral node flags. Version 1 (no flags) is
// still read: a node upgraded in place restores its own older snapshot.
const (
	snapshotVersion   uint16 = 2
	snapshotVersionV1 uint16 = 1
)

// SnapshotView is a point-in-time snapshot copy of all replicated MQTT session
// and retained-message state returned by Machine.View().
type SnapshotView struct {
	Epoch             uint64
	Sessions          map[string]*SessionRecord
	Retained          map[string]*RetainedRecord
	RetainedBytes     int64
	QoS2OutgoingBytes int64
	Ephemeral         map[uint64]struct{}
}

func newEmptyView() *SnapshotView {
	return &SnapshotView{
		Epoch:             0,
		Sessions:          make(map[string]*SessionRecord),
		Retained:          make(map[string]*RetainedRecord),
		RetainedBytes:     0,
		QoS2OutgoingBytes: 0,
		Ephemeral:         make(map[uint64]struct{}),
	}
}

// captureSnapshotLocked copies the mutable state into the snapshot representation.
// Payload slices can be shared because the machine replaces records and never
// changes their payload bytes. Caller must hold m.mu (at least RLock).
func captureSnapshotLocked(
	epoch uint64,
	sessionMap map[string]*SessionRecord,
	retainedMap map[string]*RetainedRecord,
	ephemeral map[uint64]struct{},
) snapshotWire {
	sessions := make(sessionList, 0, len(sessionMap))
	for _, s := range sessionMap {
		subs := make(subscriptionList, 0, len(s.Subscriptions))
		for _, sub := range s.Subscriptions {
			subs = append(subs, subToWire(sub))
		}
		pids := make(uint16List, 0, len(s.QoS2InboundPIDs))
		for pid := range s.QoS2InboundPIDs {
			pids = append(pids, pid)
		}
		outgoing := make(qos2OutgoingList, 0, len(s.QoS2Outgoing))
		for _, record := range s.QoS2Outgoing {
			outgoing = append(outgoing, qos2OutgoingToWire(record))
		}

		sessions = append(sessions, sessionWire{
			ClientID:         s.ClientID,
			OwnerNodeID:      s.OwnerNodeID,
			Epoch:            s.Epoch,
			QueueGeneration:  s.QueueGeneration,
			CleanSession:     s.CleanSession,
			Connected:        s.Connected,
			SessionExpiryNS:  s.SessionExpiryNS,
			DisconnectedAtNS: s.DisconnectedAtNS,
			WillPublishAtNS:  s.WillPublishAtNS,
			WillPublishing:   s.WillPublishing,
			WillLeaseUntilNS: s.WillLeaseUntilNS,
			WillAttemptID:    s.WillAttemptID,
			Will:             willToWire(s.Will),
			Subscriptions:    subs,
			QoS2InboundPIDs:  pids,
			QoS2Outgoing:     outgoing,
			UpdatedAtNS:      s.UpdatedAtNS,
		})
	}
	retained := make(retainedList, 0, len(retainedMap))
	for _, r := range retainedMap {
		retained = append(retained, retainedWire{
			Topic:            r.Topic,
			Payload:          r.Payload,
			QoS:              r.QoS,
			ExpiresAtNS:      r.ExpiresAtNS,
			PayloadFormat:    r.PayloadFormat,
			HasPayloadFormat: r.HasPayloadFormat,
			ContentType:      r.ContentType,
			ResponseTopic:    r.ResponseTopic,
			CorrelationData:  r.CorrelationData,
			UserProperties:   willUserPropertiesToWire(r.UserProperties),
			UpdatedAtNS:      r.UpdatedAtNS,
		})
	}
	var nodes nodeIDList
	for id := range ephemeral {
		nodes = append(nodes, id)
	}
	return snapshotWire{
		Version:   snapshotVersion,
		Epoch:     epoch,
		Sessions:  sessions,
		Retained:  retained,
		Ephemeral: nodes,
	}
}

// encodeSnapshot orders the captured state and serializes it outside the
// machine lock. Equal states produce byte-identical snapshots on every replica.
func encodeSnapshot(w *snapshotWire) ([]byte, error) {
	for i := range w.Sessions {
		session := &w.Sessions[i]
		slices.SortFunc(session.Subscriptions, func(a, b subscriptionWire) int { return cmp.Compare(a.Filter, b.Filter) })
		slices.Sort(session.QoS2InboundPIDs)
		slices.SortFunc(session.QoS2Outgoing, func(a, b qos2OutgoingWire) int { return cmp.Compare(a.PacketID, b.PacketID) })
	}
	slices.SortFunc(w.Sessions, func(a, b sessionWire) int { return cmp.Compare(a.ClientID, b.ClientID) })
	slices.SortFunc(w.Retained, func(a, b retainedWire) int { return cmp.Compare(a.Topic, b.Topic) })
	slices.Sort(w.Ephemeral)
	raw, err := encodeWire(w)
	if err != nil {
		return nil, fmt.Errorf("clustermqtt: encode snapshot: %w", err)
	}
	if len(raw) > MaxSnapshotBytes {
		return nil, ErrSnapshotTooLarge
	}
	return raw, nil
}

// decodeSnapshot validates and reconstructs an immutable SnapshotView from
// bounded msgp snapshot bytes, enforcing limits and uniqueness invariants.
func decodeSnapshot(data []byte, limits Limits) (*SnapshotView, error) {
	if len(data) == 0 {
		return newEmptyView(), nil
	}
	if len(data) > MaxSnapshotBytes {
		return nil, ErrSnapshotTooLarge
	}

	var w snapshotWire
	if err := decodeWire(data, &w); err != nil {
		return nil, fmt.Errorf("clustermqtt: decode snapshot: %w", err)
	}
	if w.Version != snapshotVersion && (w.Version != snapshotVersionV1 || len(w.Ephemeral) != 0) {
		return nil, fmt.Errorf("%w: %d", ErrUnsupportedSnapshotVersion, w.Version)
	}
	if len(w.Sessions) > limits.MaxSessions {
		return nil, fmt.Errorf("%w: snapshot has %d sessions (limit %d)", ErrMaxSessionsExceeded, len(w.Sessions), limits.MaxSessions)
	}
	if len(w.Retained) > limits.MaxRetainedMessages {
		return nil, fmt.Errorf("%w: snapshot has %d retained messages (limit %d)", ErrMaxRetainedMessagesExceeded, len(w.Retained), limits.MaxRetainedMessages)
	}

	view := &SnapshotView{
		Epoch:    w.Epoch,
		Sessions: make(map[string]*SessionRecord, len(w.Sessions)),
		Retained: make(map[string]*RetainedRecord, len(w.Retained)),
	}
	var outgoingBytes int64

	for i := range w.Sessions {
		sw := &w.Sessions[i]
		if sw.ClientID == "" {
			return nil, fmt.Errorf("clustermqtt: snapshot session[%d]: empty client ID", i)
		}
		if sw.Will != nil && (sw.Will.Topic == "" || sw.Will.QoS > 2) {
			return nil, fmt.Errorf("clustermqtt: snapshot session %q invalid will topic=%q qos=%d", sw.ClientID, sw.Will.Topic, sw.Will.QoS)
		}
		if len(sw.Subscriptions) > limits.MaxSubscriptionsPerSession {
			return nil, fmt.Errorf("%w: session %q has %d subscriptions", ErrMaxSubscriptionsExceeded, sw.ClientID, len(sw.Subscriptions))
		}
		if len(sw.QoS2InboundPIDs) > limits.MaxQoS2InflightPerSession {
			return nil, fmt.Errorf("%w: session %q has %d QoS 2 packet IDs", ErrMaxQoS2InflightExceeded, sw.ClientID, len(sw.QoS2InboundPIDs))
		}
		if len(sw.QoS2Outgoing) > limits.MaxQoS2InflightPerSession {
			return nil, fmt.Errorf("%w: session %q has %d outgoing QoS 2 records", ErrMaxQoS2InflightExceeded, sw.ClientID, len(sw.QoS2Outgoing))
		}

		subs := make(map[string]SubscriptionRecord, len(sw.Subscriptions))
		for _, subW := range sw.Subscriptions {
			if subW.Filter == "" || subW.QoS > 2 {
				return nil, fmt.Errorf("clustermqtt: snapshot session %q invalid subscription %q qos=%d", sw.ClientID, subW.Filter, subW.QoS)
			}
			subs[subW.Filter] = subFromWire(subW)
		}

		pids := make(map[uint16]struct{}, len(sw.QoS2InboundPIDs))
		for _, pid := range sw.QoS2InboundPIDs {
			if pid == 0 {
				return nil, fmt.Errorf("clustermqtt: snapshot session %q has zero QoS 2 packet ID", sw.ClientID)
			}
			pids[pid] = struct{}{}
		}
		outgoing := make(map[uint16]QoS2OutgoingRecord, len(sw.QoS2Outgoing))
		for _, recordWire := range sw.QoS2Outgoing {
			record := qos2OutgoingFromWire(recordWire)
			if record.PacketID == 0 || record.Sequence == 0 ||
				(record.Stage != QoS2OutgoingUnsent && record.Stage != QoS2OutgoingPublish &&
					record.Stage != QoS2OutgoingPubRel) ||
				record.SharedFilter == "" || len(record.Publish) == 0 {
				return nil, fmt.Errorf("clustermqtt: snapshot session %q has invalid outgoing QoS 2 record", sw.ClientID)
			}
			outgoing[record.PacketID] = record
			outgoingBytes += qos2OutgoingRecordBytes(record)
			if outgoingBytes > limits.MaxQoS2OutgoingBytes {
				return nil, fmt.Errorf(
					"%w: snapshot outgoing QoS 2 bytes %d exceeds limit %d",
					ErrMaxQoS2OutgoingBytesExceeded,
					outgoingBytes,
					limits.MaxQoS2OutgoingBytes,
				)
			}
		}

		view.Sessions[sw.ClientID] = &SessionRecord{
			ClientID:         sw.ClientID,
			OwnerNodeID:      sw.OwnerNodeID,
			Epoch:            sw.Epoch,
			QueueGeneration:  sw.QueueGeneration,
			CleanSession:     sw.CleanSession,
			Connected:        sw.Connected,
			SessionExpiryNS:  sw.SessionExpiryNS,
			DisconnectedAtNS: sw.DisconnectedAtNS,
			WillPublishAtNS:  sw.WillPublishAtNS,
			WillPublishing:   sw.WillPublishing,
			WillLeaseUntilNS: sw.WillLeaseUntilNS,
			WillAttemptID:    sw.WillAttemptID,
			Will:             willFromWire(sw.Will),
			Subscriptions:    subs,
			QoS2InboundPIDs:  pids,
			QoS2Outgoing:     outgoing,
			UpdatedAtNS:      sw.UpdatedAtNS,
		}
	}

	var totalBytes int64
	for i := range w.Retained {
		rw := &w.Retained[i]
		if rw.Topic == "" || len(rw.Payload) == 0 || rw.QoS > 2 {
			return nil, fmt.Errorf("clustermqtt: snapshot retained[%d]: invalid topic=%q payloadLen=%d qos=%d", i, rw.Topic, len(rw.Payload), rw.QoS)
		}
		rec := &RetainedRecord{
			Topic:            rw.Topic,
			Payload:          append([]byte(nil), rw.Payload...),
			QoS:              rw.QoS,
			ExpiresAtNS:      rw.ExpiresAtNS,
			PayloadFormat:    rw.PayloadFormat,
			HasPayloadFormat: rw.HasPayloadFormat,
			ContentType:      rw.ContentType,
			ResponseTopic:    rw.ResponseTopic,
			CorrelationData:  append([]byte(nil), rw.CorrelationData...),
			UserProperties:   willUserPropertiesFromWire(rw.UserProperties),
			UpdatedAtNS:      rw.UpdatedAtNS,
		}
		totalBytes += retainedRecordBytes(rec)
		if totalBytes > limits.MaxRetainedBytes {
			return nil, fmt.Errorf("%w: snapshot retained bytes %d exceeds limit %d", ErrMaxRetainedBytesExceeded, totalBytes, limits.MaxRetainedBytes)
		}
		view.Retained[rw.Topic] = rec
	}
	view.RetainedBytes = totalBytes
	view.QoS2OutgoingBytes = outgoingBytes
	view.Ephemeral = make(map[uint64]struct{}, len(w.Ephemeral))
	for _, id := range w.Ephemeral {
		view.Ephemeral[id] = struct{}{}
	}

	return view, nil
}
