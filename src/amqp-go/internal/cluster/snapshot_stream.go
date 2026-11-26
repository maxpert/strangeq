package cluster

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/clusterwire"
	pb "go.etcd.io/raft/v3/raftpb"
)

const (
	snapshotChunkRetries   = 3
	snapshotStreamDeadline = 10 * time.Minute
	snapshotChunkTimeout   = 30 * time.Second
	snapshotFinalTimeout   = 60 * time.Second
	// A 429 (snapshot admission full) or transient 503 needs time to clear.
	snapshotChunkBackoff = 50 * time.Millisecond
)

var (
	errSnapshotPressure = errors.New("snapshot stream aborted: journal quota is under pressure")
	errSnapshotTerm     = errors.New("snapshot message term differs from its transfer")
	errSnapshotStalled  = errors.New("snapshot stream made no progress")
)

// snapshotSource is the sender's view of one stored checkpoint's stream.
type snapshotSource interface {
	io.ReaderAt
	Size() int64
	Index() uint64
	Term() uint64
	Checksum() uint32
	Close() error
}

// snapshotPeer is the part of the peer client a stream needs.
type snapshotPeer interface {
	SnapshotChunk(ctx context.Context, address string, chunk clusterwire.SnapshotChunk) (uint64, error)
	Raft(ctx context.Context, address string, group uint64, messages []*pb.Message) error
}

// streamSnapshot sends one token MsgSnap's body as chunks, follows the
// receiver's next offset, and then delivers the token itself. The caller's
// send budget is never charged for the stream.
func streamSnapshot(ctx context.Context, src snapshotSource, peer snapshotPeer, address string,
	group uint64, msg *pb.Message, underPressure func() bool) error {
	if msg.GetTerm() != src.Term() {
		return errSnapshotTerm
	}
	ctx, cancel := context.WithTimeout(ctx, snapshotStreamDeadline)
	defer cancel()
	total := uint64(src.Size())
	buf := make([]byte, min(total, uint64(clusterwire.MaxSnapshotChunkData)))
	var offset uint64
	for failures := 0; offset < total; {
		if err := ctx.Err(); err != nil {
			return err
		}
		if underPressure != nil && underPressure() {
			return errSnapshotPressure
		}
		n := min(total-offset, uint64(len(buf)))
		if read, err := src.ReadAt(buf[:n], int64(offset)); err != nil && (read != int(n) || !errors.Is(err, io.EOF)) {
			return err
		}
		chunkCtx, stop := context.WithTimeout(ctx, snapshotChunkTimeout)
		next, err := peer.SnapshotChunk(chunkCtx, address, clusterwire.SnapshotChunk{
			Group: group, From: msg.GetFrom(), Index: src.Index(), Term: src.Term(), Checksum: src.Checksum(),
			Offset: offset, Total: total, Data: buf[:n],
		})
		stop()
		switch {
		case err != nil:
			failures++
			if failures <= snapshotChunkRetries && !sleepCtx(ctx, snapshotChunkBackoff<<(failures-1)) {
				return ctx.Err()
			}
		case next > total:
			return fmt.Errorf("snapshot receiver asked for offset %d of %d", next, total)
		case next > offset:
			failures, offset = 0, next
		default:
			// The receiver lost an earlier chunk (resume) or its staging
			// (start over); resend from where it says.
			failures, offset = failures+1, next
		}
		if failures > snapshotChunkRetries {
			return errors.Join(errSnapshotStalled, err)
		}
	}
	finalCtx, stop := context.WithTimeout(ctx, snapshotFinalTimeout)
	defer stop()
	return peer.Raft(finalCtx, address, group, []*pb.Message{msg})
}

// sendSnapshot streams a token MsgSnap to peer.
func (n *Node) sendSnapshot(peer uint64, p packet) error {
	client := n.peerClient()
	addr := address(n.view(), peer)
	if client == nil || addr == "" {
		return ErrUnavailable
	}
	var src snapshotSource
	var pressure func() bool
	if n.openTransfer != nil {
		var err error
		if src, err = n.openTransfer(p.group, p.msg.GetSnapshot().GetData()); err != nil {
			return err
		}
	} else {
		g := n.group(p.group)
		if g == nil {
			return ErrUnavailable
		}
		pressure = g.QuotaUnderPressure
		if pressure() {
			return errSnapshotPressure
		}
		tr, err := g.OpenSnapshotTransfer(p.msg.GetSnapshot().GetData())
		if err != nil {
			return err
		}
		src = tr
	}
	defer src.Close()
	err := streamSnapshot(n.ctx, src, client, addr, p.group, p.msg, pressure)
	if err == nil {
		n.snapshotsStreamed.Add(1)
	}
	return err
}

// SnapshotChunk stages one chunk of a peer's snapshot stream.
func (n *Node) SnapshotChunk(_ context.Context, chunk clusterwire.SnapshotChunk) (uint64, error) {
	group := n.group(chunk.Group)
	if group == nil {
		return 0, ErrUnavailable
	}
	v := n.view()
	if !n.enrolled(v) || chunk.From == n.cfg.Peer.ID || address(v, chunk.From) == "" {
		return 0, ErrUnavailable
	}
	return group.ReceiveSnapshotChunk(chunk.From, chunk.Index, chunk.Term, chunk.Checksum, chunk.Offset, chunk.Total, chunk.Data)
}

// prepareSnapshotTokens swaps each token MsgSnap in a validated batch for the
// local install message that PrepareSnapshotInstall builds from the staged
// stream. ErrSnapshotPending tells the sender to stream again.
func prepareSnapshotTokens(group *clusterraft.Group, messages []*pb.Message) error {
	for i, message := range messages {
		if message.GetType() != pb.MsgSnap || !clusterraft.IsSnapshotToken(message.GetSnapshot().GetData()) {
			continue
		}
		prepared, err := group.PrepareSnapshotInstall(message)
		if err != nil {
			return err
		}
		messages[i] = prepared
	}
	return nil
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
