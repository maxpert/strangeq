package clustermqtt

import (
	"cmp"
	"fmt"
	"slices"
)

const snapshotVersion uint16 = 1

// SnapshotView is a point-in-time snapshot copy of all replicated MQTT session
// and retained-message state returned by Machine.View().
type SnapshotView struct {
	Epoch         uint64
	Sessions      map[string]*SessionRecord
	Retained      map[string]*RetainedRecord
	RetainedBytes int64
}

func newEmptyView() *SnapshotView {
	return &SnapshotView{
		Epoch:         0,
		Sessions:      make(map[string]*SessionRecord),
		Retained:      make(map[string]*RetainedRecord),
		RetainedBytes: 0,
	}
}

// encodeSnapshotLocked deterministically serializes the state maps into bounded
// msgp bytes. Sessions are sorted by ClientID, subscriptions by Filter, QoS 2
// packet IDs ascending, and retained messages by Topic, so equal states produce
// byte-identical snapshots on every replica. Caller must hold m.mu (at least RLock).
func encodeSnapshotLocked(epoch uint64, sessionMap map[string]*SessionRecord, retainedMap map[string]*RetainedRecord) ([]byte, error) {
	sessions := make(sessionList, 0, len(sessionMap))
	for _, s := range sessionMap {
		subs := make(subscriptionList, 0, len(s.Subscriptions))
		for _, sub := range s.Subscriptions {
			subs = append(subs, subToWire(sub))
		}
		slices.SortFunc(subs, func(a, b subscriptionWire) int {
			return cmp.Compare(a.Filter, b.Filter)
		})

		pids := make(uint16List, 0, len(s.QoS2InboundPIDs))
		for pid := range s.QoS2InboundPIDs {
			pids = append(pids, pid)
		}
		slices.Sort(pids)

		sessions = append(sessions, sessionWire{
			ClientID:         s.ClientID,
			OwnerNodeID:      s.OwnerNodeID,
			Epoch:            s.Epoch,
			CleanSession:     s.CleanSession,
			Connected:        s.Connected,
			SessionExpiryNS:  s.SessionExpiryNS,
			DisconnectedAtNS: s.DisconnectedAtNS,
			Will:             willToWire(s.Will),
			Subscriptions:    subs,
			QoS2InboundPIDs:  pids,
			UpdatedAtNS:      s.UpdatedAtNS,
		})
	}
	slices.SortFunc(sessions, func(a, b sessionWire) int {
		return cmp.Compare(a.ClientID, b.ClientID)
	})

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
			UpdatedAtNS:      r.UpdatedAtNS,
		})
	}
	slices.SortFunc(retained, func(a, b retainedWire) int {
		return cmp.Compare(a.Topic, b.Topic)
	})

	w := snapshotWire{
		Version:  snapshotVersion,
		Epoch:    epoch,
		Sessions: sessions,
		Retained: retained,
	}
	raw, err := encodeWire(&w)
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
	if w.Version != snapshotVersion {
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

		view.Sessions[sw.ClientID] = &SessionRecord{
			ClientID:         sw.ClientID,
			OwnerNodeID:      sw.OwnerNodeID,
			Epoch:            sw.Epoch,
			CleanSession:     sw.CleanSession,
			Connected:        sw.Connected,
			SessionExpiryNS:  sw.SessionExpiryNS,
			DisconnectedAtNS: sw.DisconnectedAtNS,
			Will:             willFromWire(sw.Will),
			Subscriptions:    subs,
			QoS2InboundPIDs:  pids,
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
			UpdatedAtNS:      rw.UpdatedAtNS,
		}
		totalBytes += retainedRecordBytes(rec)
		if totalBytes > limits.MaxRetainedBytes {
			return nil, fmt.Errorf("%w: snapshot retained bytes %d exceeds limit %d", ErrMaxRetainedBytesExceeded, totalBytes, limits.MaxRetainedBytes)
		}
		view.Retained[rw.Topic] = rec
	}
	view.RetainedBytes = totalBytes

	return view, nil
}
