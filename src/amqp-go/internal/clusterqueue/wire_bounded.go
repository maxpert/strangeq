package clusterqueue

import (
	"github.com/maxpert/amqp-go/internal/wirebound"
	"github.com/tinylib/msgp/msgp"
)

const (
	maxQueueInfoList = 4096
	maxQueueNames    = 4096
)

// QueueInfoList is the queue list of a ListQueues reply.
type QueueInfoList []QueueInfo

func (l *QueueInfoList) UnmarshalMsg(b []byte) ([]byte, error) {
	s, rest, err := wirebound.ReadSlice[QueueInfo](b, maxQueueInfoList)
	*l = s
	return rest, err
}

// MarshalMsg calls the element's method directly. The generic wirebound.AppendSlice reaches it
// through an interface, which would make the encoders' stack scratch buffer escape.
func (l QueueInfoList) MarshalMsg(b []byte) ([]byte, error) {
	b = msgp.AppendArrayHeader(b, uint32(len(l)))
	for i := range l {
		var err error
		if b, err = l[i].MarshalMsg(b); err != nil {
			return b, msgp.WrapError(err, i)
		}
	}
	return b, nil
}

func (l QueueInfoList) Msgsize() int { return wirebound.SliceSize[QueueInfo](l) }

func (l QueueInfoList) IsZero() bool { return len(l) == 0 }

// QueueNames is a sorted list of queue names: a dead-letter plan, or the lent and remaining
// destinations of one transfer.
type QueueNames []string

func (n *QueueNames) UnmarshalMsg(b []byte) ([]byte, error) {
	s, rest, err := wirebound.ReadStrings(b, maxQueueNames)
	*n = s
	return rest, err
}

func (n QueueNames) MarshalMsg(b []byte) ([]byte, error) {
	return wirebound.AppendStrings(b, n), nil
}

func (n QueueNames) Msgsize() int { return wirebound.StringsSize(n) }

func (n QueueNames) IsZero() bool { return len(n) == 0 }
