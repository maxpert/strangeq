package server

import (
	"slices"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
)

// kickSettlePump starts the session's settle pump if it isn't running and tells
// it a settlement was queued. Only a pumped push session has one: any other
// session's dispatcher commits its queue itself. The caller has queued the
// settlement before it calls, and holds no session lock.
func (s *clusterSession) kickSettlePump() {
	if !s.pumped() {
		return
	}
	s.push.pumpMu.Lock()
	start := !s.push.pumpRunning
	s.push.pumpRunning = true
	s.push.pumpMu.Unlock()
	select {
	case s.push.pumpWake <- struct{}{}:
	default:
	}
	if start {
		go s.runSettlePump()
	}
}

// runSettlePump commits a push session's queued settlements, up to windowLimit
// commands in flight, and exits once the queue and the window are empty. A
// push session never claims, so its settlements are settle commands only.
func (s *clusterSession) runSettlePump() {
	var attempts [clusterqueue.MaxSettlementBatch]clusterqueue.AttemptID
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		if !s.pumpOnceLocked(&attempts) {
			return
		}
	}
}

// pumpOnceLocked issues what the window has room for and completes the oldest
// command in flight. It reports false when the pump has stopped. Nothing but
// the session's end bounds it: a slow commit is pursued, never given up on, as
// RabbitMQ never cancels a consumer for one. The caller holds s.mu.
func (s *clusterSession) pumpOnceLocked(attempts *[clusterqueue.MaxSettlementBatch]clusterqueue.AttemptID) bool {
	limit := s.windowLimit()
	for len(s.window) < limit {
		kind, n := s.settles.takeRun(attempts[:])
		if n == 0 {
			break
		}
		run := attempts[:n]
		if limit > 1 {
			run = slices.Clone(run)
		}
		if _, err := s.issueLocked(s.ctx, s.settleCommand(kind, run), n, limit > 1); err != nil {
			s.unissuedLocked(kind, run, err)
			s.stopPumpLocked()
			return false
		}
	}
	if len(s.window) == 0 {
		// A settlement queued after the check above keeps the pump alive, and
		// one queued after this check finds it stopped and starts another.
		s.push.pumpMu.Lock()
		defer s.push.pumpMu.Unlock()
		if s.settles.pending() {
			return true
		}
		s.push.pumpRunning = false
		return false
	}
	head := s.window[0]
	select {
	case <-head.done:
	default:
		s.mu.Unlock()
		select {
		case <-head.done:
		case <-s.push.pumpWake:
		case <-s.ctx.Done():
		}
		s.mu.Lock()
		if len(s.window) == 0 || s.window[0] != head {
			return true
		}
		select {
		case <-head.done:
		default:
			if s.ctx.Err() == nil {
				return true
			}
		}
	}
	// An incomplete run has already failed and cancelled the session.
	if f, _, settled, _ := s.completeHeadLocked(s.ctx); settled < f.queued {
		s.stopPumpLocked()
		return false
	}
	return true
}

func (s *clusterSession) stopPumpLocked() {
	s.push.pumpMu.Lock()
	s.push.pumpRunning = false
	s.push.pumpMu.Unlock()
}
