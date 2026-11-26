package server

import (
	"bytes"
	"net"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/protocol"
)

// The reader's short probe deadlines (queue-depth burst-drain,
// reader backpressure probe, heartbeat-less alarm probe) must not bound the whole frame
// read. A timeout that landed after ReadFrameOptimizedWithLimit had consumed
// part of a frame was treated as "RX empty" and the loop continued, so those
// bytes were gone and the next read parsed mid-frame bytes as a header
// ("frame exceeds frame-max: 4114385641-byte frame"). These tests stall
// a client inside one frame for longer than the probe and require every frame
// to arrive intact with the connection still up.

// filledPublishFrame builds a basic.publish method frame on channel 1 whose
// arguments are all fill. With fill 0xF5, a header parsed from inside the
// payload declares a ~4 GiB frame, the signature of this desync.
func filledPublishFrame(t testing.TB, size int, fill byte) []byte {
	t.Helper()
	frame := protocol.EncodeMethodFrameForChannel(1, 60, 40, bytes.Repeat([]byte{fill}, size))
	data, err := frame.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	return data
}

// writeFramesWithStall writes frames back to back, but goes quiet for stall
// before frames[stallIn] (between frames, so a probe may time out and re-park)
// and again after its first split bytes (inside the frame).
func writeFramesWithStall(client net.Conn, frames [][]byte, stallIn, split int, stall time.Duration) <-chan error {
	errc := make(chan error, 1)
	go func() {
		for i, f := range frames {
			if i == stallIn {
				time.Sleep(stall)
				if _, err := client.Write(f[:split]); err != nil {
					errc <- err
					return
				}
				time.Sleep(stall)
				f = f[split:]
			}
			if _, err := client.Write(f); err != nil {
				errc <- err
				return
			}
		}
		errc <- nil
	}()
	return errc
}

// expectFrames requires want (wire bytes) to arrive on FrameQueue intact and
// in order, with the reader still running.
func expectFrames(t *testing.T, conn *protocol.Connection, readerDone <-chan struct{}, want [][]byte) {
	t.Helper()
	timeout := time.After(5 * time.Second)
	for i, w := range want {
		select {
		case f := <-conn.FrameQueue:
			if f == nil {
				t.Fatalf("frame %d: FrameQueue closed (reader exited)", i)
			}
			got, err := f.MarshalBinary()
			if err != nil {
				t.Fatalf("frame %d: MarshalBinary: %v", i, err)
			}
			if !bytes.Equal(got, w) {
				t.Fatalf("frame %d desynced: got type=%d channel=%d size=%d, want %d bytes",
					i, f.Type, f.Channel, f.Size, len(w))
			}
		case <-readerDone:
			t.Fatalf("frame %d: reader exited (connection dropped) instead of finishing the stalled frame", i)
		case <-timeout:
			t.Fatalf("frame %d: timed out", i)
		}
	}
	select {
	case <-readerDone:
		t.Fatal("reader exited after the stalled frame")
	default:
	}
}

// TestReaderDepthDrain_StallInsideFrameKeepsFraming covers this desync path: a
// cluster publish parked on journal pressure arms the depth gate, the liveness
// timer starts a burst-drain with a 5 ms deadline that overrides the heartbeat
// deadline, and the producer stalls inside a frame. Every split point inside
// the frame is checked: mid-header, at the header/payload boundary, mid-payload
// and just before the frame-end octet.
func TestReaderDepthDrain_StallInsideFrameKeepsFraming(t *testing.T) {
	const size = 64
	frameLen := len(filledPublishFrame(t, size, 0xF5))
	for _, split := range []int{3, 7, 7 + 20, frameLen - 1} {
		t.Run("", func(t *testing.T) {
			srv := makeTestServer()
			srv.Connections = map[string]*protocol.Connection{}
			srv.readerBackpressureProbe = 5 * time.Millisecond
			srv.depthLivenessProbe = 20 * time.Millisecond
			conn, client := registerPauseConn(t, srv)
			conn.HeartbeatSec.Store(10) // the deadline a real producer has
			conn.HasPublished.Store(true)
			g := &fakeDepthGate{}
			g.hwm.Store(true) // pinned: only the burst-drain reads
			conn.SetDepthGate(g)

			readerDone := make(chan struct{})
			go srv.readFrames(srv.runtimeFor(conn), readerDone)

			frames := [][]byte{
				filledPublishFrame(t, size, 0xF5),
				filledPublishFrame(t, size, 0xF5),
				filledPublishFrame(t, size, 0xF6),
			}
			writeErr := writeFramesWithStall(client, frames, 1, split, 60*time.Millisecond)
			expectFrames(t, conn, readerDone, frames)
			if err := <-writeErr; err != nil {
				t.Fatalf("client write: %v", err)
			}

			close(conn.Done)
			client.Close()
			<-readerDone
		})
	}
}

// TestReaderBackpressureProbe_StallInsideFrameKeepsFraming checks that, with heartbeats off and a
// backlog (FrameQueue full, one frame pending), the probe reads one frame under a probe-length
// deadline. A quiet peer between frames must re-park, not close, and a stall inside a frame must not
// drop its first bytes.
func TestReaderBackpressureProbe_StallInsideFrameKeepsFraming(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()

	srv := makeTestServer()
	srv.Config.Network.ReaderOverflowFlowBytes = 0
	srv.Config.Network.ReaderOverflowHardCapBytes = 1 << 30
	srv.readerBackpressureProbe = 10 * time.Millisecond

	conn := newOverflowTestConn(serverConn) // FrameQueue cap 1, hb 0
	// Also covers a Connection whose Reader is not a *bufio.Reader: readFrames
	// wraps it so the probe can Peek.
	conn.Reader = serverConn

	readerDone := make(chan struct{})
	go srv.readFrames(srv.runtimeFor(conn), readerDone)

	frames := [][]byte{
		filledPublishFrame(t, 32, 0xF1), // FrameQueue
		filledPublishFrame(t, 32, 0xF2), // pending: the reader parks on the hand-off
		filledPublishFrame(t, 32, 0xF5), // read by a probe, stalled mid-payload
		filledPublishFrame(t, 32, 0xF6),
	}
	writeErr := writeFramesWithStall(clientConn, frames, 2, 7+10, 80*time.Millisecond)
	select {
	case err := <-writeErr:
		if err != nil {
			t.Fatalf("client write: %v", err)
		}
	case <-readerDone:
		t.Fatal("reader exited (connection dropped) while the client stalled inside a frame")
	case <-time.After(5 * time.Second):
		t.Fatal("client writes never completed")
	}
	expectFrames(t, conn, readerDone, frames)

	close(conn.Done)
	clientConn.Close()
	<-readerDone
}

// TestReaderAlarmProbe_StallInsideFrameKeepsFraming checks that, with heartbeats off and a pausing
// alarm raised, the alarm-park liveness probe reads under the probe deadline. A quiet peer between
// frames must re-park, not close, and a stall inside a frame must not drop its first bytes.
func TestReaderAlarmProbe_StallInsideFrameKeepsFraming(t *testing.T) {
	srv := makeTestServer()
	srv.Connections = map[string]*protocol.Connection{}
	srv.alarmParkProbe = 10 * time.Millisecond
	conn, client := registerPauseConn(t, srv)
	conn.HeartbeatSec.Store(0)
	conn.HasPublished.Store(true)
	srv.applyAlarmBits(AlarmMemory)

	readerDone := make(chan struct{})
	go srv.readFrames(srv.runtimeFor(conn), readerDone)

	frames := [][]byte{
		filledPublishFrame(t, 32, 0xF5),
		filledPublishFrame(t, 32, 0xF6),
	}
	writeErr := writeFramesWithStall(client, frames, 0, 7+10, 80*time.Millisecond)
	expectFrames(t, conn, readerDone, frames)
	if err := <-writeErr; err != nil {
		t.Fatalf("client write: %v", err)
	}

	close(conn.Done)
	client.Close()
	<-readerDone
}
