package cluster

import (
	"context"
	"errors"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
)

// ReadBorrowedBodiesLocal answers a lent-body read from this node's own
// replica of shard, with no leader hop and no quorum fence. The reply is the
// replica's applied state, a committed prefix that can trail the leader, so
// the caller must treat a body that is not found as lag and ask the fenced
// QueryShard. A node with no replica of the shard returns ErrUnavailable, and
// saturated reply slots return clusterraft.ErrBusy.
func (n *Node) ReadBorrowedBodiesLocal(ctx context.Context, shard uint64, request []byte) ([]byte, error) {
	if !n.dataShard(shard) || !clusterqueue.IsBorrowedBodyRequest(request) {
		return nil, errInvalidRead
	}
	if err := n.Ready(); err != nil {
		return nil, err
	}
	g := n.group(shard)
	if g == nil {
		return nil, ErrUnavailable
	}
	return g.CaptureApplied(ctx, func(machine clusterraft.Machine) (func() ([]byte, error), int, error) {
		query, ok := machine.(interface {
			CaptureBorrowedBodies([]byte) (func() ([]byte, error), int, error)
		})
		if !ok {
			return nil, 0, errInvalidRead
		}
		encode, size, err := query.CaptureBorrowedBodies(request)
		if errors.Is(err, clusterqueue.ErrInvalidCommand) {
			return nil, 0, errInvalidRead
		}
		return encode, size, err
	})
}
