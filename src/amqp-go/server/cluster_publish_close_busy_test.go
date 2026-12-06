package server

import (
	"encoding/binary"
	"fmt"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// A busy refusal is made before the log, so resubmitting cannot duplicate a
// commit, and a publish the broker read before a close must be stored.
// RabbitMQ stores it: ra takes every command into its log, and overload blocks
// the reader through credit flow instead of refusing a publish, so a channel
// routes what it read before channel.close. The tests below signal the close
// before the processor reaches the burst, as the reader does when the
// processor lags the socket, and run on the synctest clock.

func isPublishCommand(c *clusterqueue.QueueCommand) bool {
	return c.Kind == clusterqueue.PublishBatch || c.Kind == clusterqueue.PublishMessage
}

// refuseBusyFor refuses every publish before the log, windowed or not, for d
// from now. d is longer than the bound under test, so a missing bound shows as
// a wrong close time instead of a hang.
func (w *windowRig) refuseBusyFor(d time.Duration) {
	until := time.Now().Add(d)
	w.wf.refuseAccept = func(int) error {
		if time.Now().Before(until) {
			return clusterraft.ErrBusy
		}
		return nil
	}
	w.plan = func(c clusterqueue.QueueCommand, _ int) faultMode {
		if isPublishCommand(&c) && time.Now().Before(until) {
			return faultBusy
		}
		return faultPass
	}
}

// foreignBusyRefusal has another publisher's proposal to the rig's shard
// refused as busy, its connection gone during the backoff, so the shard keeps
// the hint a busy refusal leaves.
func (w *windowRig) foreignBusyRefusal() {
	w.t.Helper()
	refused := false
	w.plan = func(c clusterqueue.QueueCommand, _ int) faultMode {
		if isPublishCommand(&c) && !refused {
			refused = true
			return faultBusy
		}
		return faultPass
	}
	done := make(chan struct{})
	foreign := &capacityWaiter{done: done, beforeWait: func() { close(done) }}
	_, err := w.b.publishRecordWaiting(foreign, clusterTarget{Queue: w.queue}, w.b.publishRecord(nil, []byte("foreign")), len("foreign"), nil)
	require.ErrorIs(w.t, err, errCapacityWaitAborted)
	require.EqualValues(w.t, 1, w.b.capacity.hinted.Load(), "anti-vacuity: the busy refusal left the shard's hint")
}

// requireCloseOK reads the close-ok of tc's close as the next frame. It waits
// past the busy refusals the tests script (two RPC deadlines) on the synctest
// clock, and short of the pipe's ten-second read deadline, so a close held too
// long fails on its close time, with the frame processor finished.
func (w *windowRig) requireCloseOK(tc closeDepthCase) {
	w.t.Helper()
	var frame *protocol.Frame
	select {
	case frame = <-w.output:
	case <-time.After(9 * time.Second):
	}
	require.NotNil(w.t, frame, "no close-ok within 9s")
	require.Equal(w.t, uint8(protocol.FrameMethod), frame.Type)
	require.GreaterOrEqual(w.t, len(frame.Payload), 4)
	class, method := binary.BigEndian.Uint16(frame.Payload), binary.BigEndian.Uint16(frame.Payload[2:])
	if tc.conn {
		require.EqualValues(w.t, 10, class)
		require.EqualValues(w.t, protocol.ConnectionCloseOK, method)
		return
	}
	require.EqualValues(w.t, 20, class)
	require.EqualValues(w.t, protocol.ChannelCloseOK, method)
}

// signalClose signals tc's close without queuing its frame.
func (w *windowRig) signalClose(tc closeDepthCase) {
	rt := w.srv.runtimeFor(w.conn)
	if tc.conn {
		rt.requestClose()
		return
	}
	rt.abortChannel(w.ch.ID)
}

// retryBusyUntilAborted runs busy retries on wait until a wait ends it, and
// fails fast, on the synctest clock, if nothing does within two deadlines.
func retryBusyUntilAborted(t *testing.T, wait *capacityWaiter) {
	t.Helper()
	var busy busyBackoff
	start := time.Now()
	for time.Since(start) <= 2*clusterRPCDeadline {
		if err := busy.wait(wait); err != nil {
			require.ErrorIs(t, err, errCapacityWaitAborted)
			return
		}
	}
	t.Fatalf("busy retries ran %s through a close: nothing bounds them", time.Since(start))
}

var closeOnlyCases = []closeDepthCase{closeDepthCases[0], closeDepthCases[2]}

// The log refuses the windowed burst once as busy. The burst is retried, after
// the wait for the hint the refusal leaves, and stored before close-ok. A
// one-message burst goes through the single-record path after the refusal.
func TestPublishBurstRefusedBusyIsStoredBeforeAClose(t *testing.T) {
	for _, n := range []int{1, 3} {
		for _, tc := range closeDepthCases {
			t.Run(fmt.Sprintf("%d bodies, %s", n, tc.name), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					w := newWindowRig(t, nil)
					w.ch.ConfirmMode.Store(tc.confirm)
					w.wf.refuseAccept = func(call int) error {
						if call == 1 {
							return clusterraft.ErrBusy
						}
						return nil
					}
					bodies := numbered("b", 0, n)
					for _, body := range bodies {
						w.enqueueMessage("", w.queue, body, false)
					}
					w.sendClose(tc)
					w.start()
					w.requireStoredBeforeCloseOK(tc, bodies)
					_, _, _, submits := w.wf.stats()
					require.Equal(t, 1, submits, "anti-vacuity: the log refused the windowed burst once")
				})
			})
		}
	}
}

// Another publisher's busy refusal left the shard's hint; this connection's
// proposals were never refused. Its burst waits out the hint and is stored
// before close-ok.
func TestPublishBurstOnAnotherPublishersBusyHintIsStoredBeforeAClose(t *testing.T) {
	for _, n := range []int{1, 3} {
		for _, tc := range closeDepthCases {
			t.Run(fmt.Sprintf("%d bodies, %s", n, tc.name), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					w := newWindowRig(t, nil)
					w.ch.ConfirmMode.Store(tc.confirm)
					w.foreignBusyRefusal()
					bodies := numbered("b", 0, n)
					for _, body := range bodies {
						w.enqueueMessage("", w.queue, body, false)
					}
					w.sendClose(tc)
					w.start()
					w.requireStoredBeforeCloseOK(tc, bodies)
					_, _, _, submits := w.wf.stats()
					require.Zero(t, submits, "anti-vacuity: the hint sent the burst to the synchronous path")
				})
			})
		}
	}
}

// A busy refusal, then the resubmission finds the shard full. The full shard's
// wait still ends on the close at once (FU2 owns what it answers): busy must
// not carry into it and hold close-ok for the busy bound.
func TestBusyDoesNotCarryIntoAFullShardWaitAtAClose(t *testing.T) {
	for _, tc := range closeOnlyCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := newWindowRig(t, nil)
				w.ch.ConfirmMode.Store(false)
				w.wf.refuseAccept = func(call int) error {
					if call == 1 {
						return clusterraft.ErrBusy
					}
					return nil
				}
				w.plan = func(c clusterqueue.QueueCommand, _ int) faultMode {
					if isPublishCommand(&c) {
						return faultFull
					}
					return faultPass
				}
				for _, body := range numbered("b", 0, 3) {
					w.enqueueMessage("", w.queue, body, false)
				}
				w.sendClose(tc)
				start := time.Now()
				w.start()
				w.requireCloseOK(tc)
				elapsed := time.Since(start)
				require.NotEmpty(t, w.log.of(clusterqueue.PublishBatch, clusterqueue.PublishMessage),
					"anti-vacuity: the resubmission after the busy refusal found the shard full")
				require.Less(t, elapsed, clusterRPCDeadline,
					"a full shard's wait ends on the close; the busy refusal before it must not hold close-ok")
			})
		})
	}
}

// Under sustained busy, three bursts read before the close all retry through
// it, and close-ok comes exactly one RPC deadline after the close was first
// seen, not one deadline per burst.
func TestBusyRetriesOfManyBurstsHoldACloseForOneRPCDeadline(t *testing.T) {
	for _, tc := range closeOnlyCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := newWindowRig(t, nil)
				w.ch.ConfirmMode.Store(false)
				_, err := w.b.DeclareQueue("other", true, false, false, nil)
				require.NoError(t, err)
				w.refuseBusyFor(2 * clusterRPCDeadline)
				for i, queue := range []string{w.queue, "other", w.queue} {
					for _, body := range numbered(fmt.Sprintf("b%d-", i), 0, 2-i%2) {
						w.enqueueMessage("", queue, body, false)
					}
				}
				w.sendClose(tc)
				start := time.Now()
				w.start()
				w.requireCloseOK(tc)
				require.Equal(t, clusterRPCDeadline, time.Since(start),
					"busy retries through a close end one RPC deadline after the close was first seen")
			})
		})
	}
}

// The same bound at the waiter: three waiters of the same close, one after
// the other, share one deadline. Each burst, and each single of a burst, has a
// waiter of its own.
func TestBusyRetriesShareOneRPCDeadlinePerClose(t *testing.T) {
	for _, tc := range closeOnlyCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := newWindowRig(t, nil)
				w.burst.channelID = w.ch.ID
				w.signalClose(tc)
				start := time.Now()
				for range 3 {
					retryBusyUntilAborted(t, w.burst.waiter())
				}
				require.Equal(t, clusterRPCDeadline, time.Since(start),
					"busy retries of every waiter on one close end one RPC deadline after the first saw it")
			})
		})
	}
}

// A connection that is gone ends busy retries through a close at once.
func TestBusyRetriesThroughACloseEndWhenTheConnectionIsGone(t *testing.T) {
	for _, tc := range closeOnlyCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := newWindowRig(t, nil)
				w.burst.channelID = w.ch.ID
				w.signalClose(tc)
				wait := w.burst.waiter()
				gone := make(chan struct{})
				go func() {
					defer close(gone)
					time.Sleep(time.Second)
					close(w.conn.Done)
				}()
				defer func() { <-gone }()
				start := time.Now()
				retryBusyUntilAborted(t, wait)
				require.Equal(t, time.Second, time.Since(start),
					"busy retries run through the close until the connection is gone, then end at once")
			})
		})
	}
}

// BenchmarkClusterBurstWaiter is the waiter every settled windowed batch and
// every synchronous burst builds, with the connection's and the channel's close
// requests it watches.
func BenchmarkClusterBurstWaiter(b *testing.B) {
	server, client := net.Pipe()
	b.Cleanup(func() { _ = server.Close(); _ = client.Close() })
	srv := &Server{}
	conn := protocol.NewConnection(server)
	srv.runtimeFor(conn)
	burst := &clusterPublishBurst{server: srv, conn: conn, channelID: 1}
	b.ReportAllocs()
	for b.Loop() {
		if burst.waiter().done == nil {
			b.Fatal("a pure publisher's waiter waits for the connection")
		}
	}
}
