package clusterqueue

import (
	"fmt"
	"io"
)

// spanLease keeps one journal span readable for every cold body that refs it.
// The first body in a span retains it and the last one to leave releases it.
// Leases are local: they never change replicated state or replies.
type spanLease struct {
	reader  io.ReaderAt
	release func()
	refs    int
	key     [2]int64
	owner   map[[2]int64]*spanLease
}

// acquireSpanLease returns the lease for [start, end), retaining the span on first use.
func acquireSpanLease(state *machineState, source interface {
	Retain() (io.ReaderAt, func(), error)
}, start, end int64) (*spanLease, error) {
	return state.retainSpan(start, end, func(int64, int64) (io.ReaderAt, func(), error) { return source.Retain() })
}

// retainSpan re-pins one span for a restored body. retain's reader has offset 0 == start.
func (s *machineState) retainSpan(start, end int64, retain func(int64, int64) (io.ReaderAt, func(), error)) (*spanLease, error) {
	if start < 0 || end <= start {
		return nil, fmt.Errorf("invalid journal span [%d,%d)", start, end)
	}
	key := [2]int64{start, end}
	if lease := s.spanLeases[key]; lease != nil {
		lease.refs++
		return lease, nil
	}
	reader, release, err := retain(start, end)
	if err != nil {
		return nil, err
	}
	if s.spanLeases == nil {
		s.spanLeases = make(map[[2]int64]*spanLease)
	}
	lease := &spanLease{reader: reader, release: release, refs: 1, key: key, owner: s.spanLeases}
	s.spanLeases[key] = lease
	return lease, nil
}

func (l *spanLease) unref() {
	l.refs--
	if l.refs == 0 {
		delete(l.owner, l.key)
		l.release()
	}
}
