package clusterqueue

import (
	"fmt"
	"maps"
	"slices"
)

func errHeaderOrder(what string) error {
	return fmt.Errorf("%w: %s not strictly increasing", errInvalidRefSnapshot, what)
}

// wire is the header as it is encoded. Maps become lists sorted by key. Messages are not
// carried: h.Queues and the dead-letter count stand for them.
func (h *refSnapshotHeader) wire() snapshotHeaderWire {
	s := &h.State
	w := snapshotHeaderWire{Format: h.Format, LastQueue: s.LastQueue, LastDeadLetter: s.LastDeadLetter,
		BorrowReleases: s.BorrowReleases, DedupTick: s.DedupTick, DedupHorizon: s.DedupHorizon}
	for _, name := range slices.Sorted(maps.Keys(s.Queues)) {
		q := s.Queues[name]
		qw := queueHeader{Name: name, ID: q.ID, Spec: q.Spec, LastSession: q.LastSession, LastMessage: q.LastMessage,
			LastAttempt: q.LastAttempt, LastAssignedSession: q.LastAssignedSession, Ready: h.Queues[name].Ready,
			LastActiveUnixNS: q.LastActiveUnixNS, HadConsumer: q.hadConsumer, ExclusiveOwner: q.exclusiveOwner}
		for _, id := range slices.Sorted(maps.Keys(q.Sessions)) {
			sess := q.Sessions[id]
			sw := sessionHeader{ID: id, Owner: sess.Owner, Prefetch: sess.Prefetch, Consumer: sess.Consumer,
				AutoAssign: sess.AutoAssign, Exclusive: sess.Exclusive, AssignedThrough: sess.AssignedThrough,
				RegisteredCredit: sess.RegisteredCredit, Deadline: sess.Deadline, Sequence: sess.Sequence,
				LastKey: wireKey(sess.LastKey), Last: wireOutcome(sess.Last), Node: sess.Gateway.Node, Boot: sess.Gateway.Boot}
			for _, e := range sess.Ring {
				sw.Ring = append(sw.Ring, wireRingEntry{Seq: e.Seq, Key: wireKey(e.Key), Last: wireOutcome(e.Last)})
			}
			qw.Sessions = append(qw.Sessions, sw)
		}
		counts := h.Queues[name].Flights
		for _, id := range slices.Sorted(maps.Keys(counts)) {
			qw.Flights = append(qw.Flights, flightCount{Session: id, Count: counts[id]})
		}
		w.Queues = append(w.Queues, qw)
	}
	for _, id := range slices.Sorted(maps.Keys(s.DeadLetters)) {
		w.DeadLetters = append(w.DeadLetters, s.DeadLetters[id].DeadLetterTransfer)
	}
	for _, r := range s.Enqueuers {
		w.Enqueuers = append(w.Enqueuers, wireEnqueuer(r))
	}
	for _, k := range s.CopyKeys {
		w.CopyKeys = append(w.CopyKeys, wireCopyKey(k))
	}
	return w
}

// header rebuilds the state a header describes, with no message in it. It refuses a list that
// isn't strictly increasing by key, so every accepted blob is the one encoding of its state.
func (w *snapshotHeaderWire) header() (refSnapshotHeader, error) {
	h := refSnapshotHeader{Format: w.Format, DeadLetters: uint64(len(w.DeadLetters)),
		Queues: make(map[string]refQueueCounts, len(w.Queues))}
	s := &h.State
	s.LastQueue, s.LastDeadLetter, s.BorrowReleases = w.LastQueue, w.LastDeadLetter, w.BorrowReleases
	s.DedupTick, s.DedupHorizon = w.DedupTick, w.DedupHorizon
	s.Queues = make(map[string]*queueState, len(w.Queues))
	for i := range w.Queues {
		qw := &w.Queues[i]
		if i > 0 && w.Queues[i-1].Name >= qw.Name {
			return h, errHeaderOrder("queues")
		}
		q := &queueState{ID: qw.ID, Spec: qw.Spec, LastSession: qw.LastSession, LastMessage: qw.LastMessage,
			LastAttempt: qw.LastAttempt, LastAssignedSession: qw.LastAssignedSession, LastActiveUnixNS: qw.LastActiveUnixNS,
			hadConsumer: qw.HadConsumer, exclusiveOwner: qw.ExclusiveOwner}
		if len(qw.Sessions) != 0 {
			q.Sessions = make(map[SessionID]*sessionState, len(qw.Sessions))
		}
		for j := range qw.Sessions {
			sw := &qw.Sessions[j]
			if j > 0 && qw.Sessions[j-1].ID >= sw.ID {
				return h, errHeaderOrder("sessions")
			}
			sess := &sessionState{Owner: sw.Owner, Prefetch: sw.Prefetch, Consumer: sw.Consumer, AutoAssign: sw.AutoAssign,
				Exclusive: sw.Exclusive, AssignedThrough: sw.AssignedThrough, RegisteredCredit: sw.RegisteredCredit,
				Deadline: sw.Deadline, Sequence: sw.Sequence, LastKey: commandKey(sw.LastKey), Last: outcome(sw.Last),
				Gateway: Gateway{Node: sw.Node, Boot: sw.Boot}}
			for _, e := range sw.Ring {
				sess.Ring = append(sess.Ring, ringEntry{Seq: e.Seq, Key: commandKey(e.Key), Last: outcome(e.Last)})
			}
			q.Sessions[sw.ID] = sess
		}
		counts := refQueueCounts{Ready: qw.Ready}
		if len(qw.Flights) != 0 {
			counts.Flights = make(map[SessionID]uint64, len(qw.Flights))
		}
		for j, f := range qw.Flights {
			if j > 0 && qw.Flights[j-1].Session >= f.Session {
				return h, errHeaderOrder("flight counts")
			}
			counts.Flights[f.Session] = f.Count
		}
		s.Queues[qw.Name] = q
		h.Queues[qw.Name] = counts
	}
	if len(w.DeadLetters) != 0 {
		s.DeadLetters = make(map[uint64]pendingDeadLetter, len(w.DeadLetters))
	}
	for i, t := range w.DeadLetters {
		if i > 0 && w.DeadLetters[i-1].ID >= t.ID {
			return h, errHeaderOrder("dead letters")
		}
		s.DeadLetters[t.ID] = pendingDeadLetter{DeadLetterTransfer: t}
	}
	for _, r := range w.Enqueuers {
		s.Enqueuers = append(s.Enqueuers, EnqueuerRecord(r))
	}
	for _, k := range w.CopyKeys {
		s.CopyKeys = append(s.CopyKeys, CopyKey(k))
	}
	return h, nil
}
