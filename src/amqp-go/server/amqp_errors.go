package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"syscall"
	"time"
	"unicode/utf8"

	amqperrors "github.com/maxpert/amqp-go/errors"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/protocol"
	"go.uber.org/zap"
)

// ChannelError is a soft (channel-scoped) AMQP exception. Returning one from a
// handler closes ONLY that channel; the connection keeps running. It lives in
// package server (not errors/): it is dispatcher control flow, and its
// unexported sent flag records server protocol state (whether the close frame
// is already on the wire), which no other package should see.
type ChannelError struct {
	Code              uint16
	Text              string // full reply-text, e.g. "NOT_FOUND - no queue 'q' in vhost '/'"
	ClassID, MethodID uint16
	Cause             error // optional, for logs only (never sent on the wire)
	sent              bool  // channel.close already written by the raising site
}

func (e *ChannelError) Error() string {
	return fmt.Sprintf("channel exception %d (%d.%d): %s", e.Code, e.ClassID, e.MethodID, e.Text)
}
func (e *ChannelError) Unwrap() error { return e.Cause }

// ConnectionError is a hard AMQP exception: connection.close is sent, then the
// connection is torn down after close-ok (or connectionCloseOKTimeout).
type ConnectionError struct {
	Code              uint16
	Text              string
	ClassID, MethodID uint16
	Cause             error
	sent              bool
}

func (e *ConnectionError) Error() string {
	return fmt.Sprintf("connection exception %d (%d.%d): %s", e.Code, e.ClassID, e.MethodID, e.Text)
}
func (e *ConnectionError) Unwrap() error { return e.Cause }

// isSoftCode reports AMQP 0-9-1 channel-level reply codes (matching
// RabbitMQ's soft/hard classification).
func isSoftCode(code uint16) bool {
	switch code {
	case 311, 312, 313, 403, 404, 405, 406:
		return true
	}
	return false
}

// errNoCurrentQueue is the sentinel behind an empty queue name with no
// previously declared queue on the channel (see resolveQueueName).
var errNoCurrentQueue = errors.New("no previously declared queue")

// isConnIOError is the internal "the socket is dead" detector. It only works
// if write errors are wrapped with %w at their raising sites.
// A context error from a cluster call wraps context.DeadlineExceeded, which is a
// net.Error too; it says nothing about the socket.
func isConnIOError(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return false
	}
	var ne net.Error
	return errors.Is(err, net.ErrClosed) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrClosedPipe) ||
		errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNRESET) || errors.As(err, &ne)
}

// channelError sends channel.close (idempotently), marks the channel closing,
// and returns a *ChannelError with sent=true. Handlers `return s.channelError(...)`.
func (s *Server) channelError(conn *protocol.Connection, channelID, code uint16, text string, classID, methodID uint16) *ChannelError {
	if channelID == 0 || !isSoftCode(code) {
		// A channel-level code on channel 0 is a connection error, and a hard
		// code never goes out on channel.close (the documented tx-commit 541
		// bypasses this helper entirely). Convert to the hard path:
		// failConnection sends connection.close; the returned error records
		// that the wire is already handled.
		s.connectionError(conn, code, text, classID, methodID)
		return &ChannelError{Code: code, Text: text, ClassID: classID, MethodID: methodID, sent: true}
	}
	// RabbitMQ formats every reply text with chars_limit 255. A text that is
	// still over 255 bytes (multibyte characters) does not fit the shortstr:
	// the close cannot be encoded and the connection fails with a bare 541
	// INTERNAL_ERROR and class/method 0 (live pf3 A53, A56).
	if text = rmqCharsLimit(text); len(text) > 255 {
		s.connectionError(conn, amqperrors.InternalError, "INTERNAL_ERROR", 0, 0)
		return &ChannelError{Code: amqperrors.InternalError, Text: "INTERNAL_ERROR", sent: true}
	}
	rt := s.runtimeFor(conn)
	if rt.markChannelClosing(channelID) {
		s.sendChannelClose(conn, channelID, code, text, classID, methodID)
	}
	s.Log.Warn("channel error",
		zap.String("connection_id", conn.ID),
		zap.Uint16("channel_id", channelID),
		zap.Uint16("code", code),
		zap.String("text", text))
	return &ChannelError{Code: code, Text: text, ClassID: classID, MethodID: methodID, sent: true}
}

// RMQReplyText builds a reply text the way RabbitMQ does
// (rabbit_binary_generator.erl amqp_exception_explanation/2):
// io_lib:format("~ts - ~ts", ..., [{chars_limit, 255}]), which keeps 252
// characters and appends "..." when the text is longer than 255.
func RMQReplyText(name, explanation string) string {
	return rmqCharsLimit(name + " - " + explanation)
}

// rmqCharsLimit applies io_lib:format's chars_limit 255 to a reply text.
func rmqCharsLimit(text string) string {
	if utf8.RuneCountInString(text) <= 255 {
		return text
	}
	runes := []rune(text)
	return string(runes[:252]) + "..."
}

// connectionError starts the connection close handshake (idempotently) and
// returns a *ConnectionError with sent=true.
func (s *Server) connectionError(conn *protocol.Connection, code uint16, text string, classID, methodID uint16) *ConnectionError {
	rt := s.runtimeFor(conn)
	s.failConnection(rt, code, text, classID, methodID)
	return &ConnectionError{Code: code, Text: text, ClassID: classID, MethodID: methodID, sent: true}
}

// failConnection sends connection.close exactly once per connection: it
// stops sending everything else, and force-closes the socket after
// closeOKTimeout if the client never replies close-ok.
func (s *Server) failConnection(rt *connRuntime, code uint16, text string, classID, methodID uint16) {
	if !rt.connClosing.CompareAndSwap(false, true) {
		return
	}
	rt.closeHandshakeStarted.Store(true)
	// Record the bounded close cause BEFORE closing. The
	// runtime once-guard means a hard-close site that already recorded its own
	// cause (e.g. write_error, lease_close) keeps it; this is the code-derived
	// fallback for every other server-initiated close.
	s.recordCloseCause(rt, connectionCloseCauseForCode(code))
	// Unblock a reader parked in a lease wait; the connection is
	// closing; the reader pairs nil leases from here and keeps reading so the
	// client's close-ok is seen (covers BOTH branches below: the close frame
	// sent, or the socket already dead).
	rt.leaseCancel()
	rt.requestClose()
	conn := rt.conn
	if rt.handshakeDone.Load() {
		// Durable confirms are real; deliver them before the close (best-effort).
		_ = s.drainConfirmNacks(conn)
		_ = s.flushAllChannelConfirms(conn)
	}
	s.Log.Warn("connection error",
		zap.String("connection_id", conn.ID),
		zap.Uint16("code", code),
		zap.String("text", text),
		zap.Uint16("class_id", classID),
		zap.Uint16("method_id", methodID))
	if err := s.sendConnectionClose(conn, code, text, classID, methodID); err != nil {
		conn.Closed.Store(true)
		_ = conn.Conn.Close()
		return
	}
	t := time.AfterFunc(s.closeOKTimeout(), func() {
		conn.Closed.Store(true)
		_ = conn.Conn.Close()
	})
	rt.closeTimer.Store(t)
}

// malformed is the standard reply for an unparseable method payload:
// connection.close 502 SYNTAX_ERROR.
func (s *Server) malformed(conn *protocol.Connection, err error, classID, methodID uint16) *ConnectionError {
	return s.connectionError(conn, amqperrors.SyntaxError,
		fmt.Sprintf("SYNTAX_ERROR - malformed %d.%d: %v", classID, methodID, err), classID, methodID)
}

// frameCtx captures where a frame was being processed when an error was
// raised, for error classification (class/method echo in close frames).
type frameCtx struct {
	channel, classID, methodID uint16
}

// methodIDs extracts class and method IDs from a method frame's payload.
func methodIDs(f *protocol.Frame) (classID, methodID uint16, isMethod bool) {
	if f.Type != protocol.FrameMethod || len(f.Payload) < 4 {
		return 0, 0, false
	}
	classID = (uint16(f.Payload[0]) << 8) | uint16(f.Payload[1])
	methodID = (uint16(f.Payload[2]) << 8) | uint16(f.Payload[3])
	return classID, methodID, true
}

// classify maps an arbitrary handler error to a *ChannelError or a
// *ConnectionError. Every result is already sent on the wire (the
// raising helpers are idempotent), except a handler-constructed typed error
// whose sent flag is false.
func (s *Server) classify(rt *connRuntime, fc frameCtx, err error) error {
	var ce *ChannelError
	if errors.As(err, &ce) {
		if ce.ClassID == 0 {
			ce.ClassID = fc.classID
		}
		if ce.MethodID == 0 {
			ce.MethodID = fc.methodID
		}
		if !ce.sent {
			s.channelError(rt.conn, fc.channel, ce.Code, ce.Text, ce.ClassID, ce.MethodID)
			ce.sent = true
		}
		return ce
	}
	var cne *ConnectionError
	if errors.As(err, &cne) {
		if cne.ClassID == 0 {
			cne.ClassID = fc.classID
		}
		if cne.MethodID == 0 {
			cne.MethodID = fc.methodID
		}
		if !cne.sent {
			s.failConnection(rt, cne.Code, cne.Text, cne.ClassID, cne.MethodID)
			cne.sent = true
		}
		return cne
	}
	if errors.Is(err, errNoCurrentQueue) {
		// RabbitMQ expand_queue_name_shortcut raises not_found; deliberately
		// not the AMQP-XML "502", which is a hard code.
		return s.channelError(rt.conn, fc.channel, amqperrors.NotFound,
			"NOT_FOUND - no previously declared queue", fc.classID, fc.methodID)
	}
	// Every known broker semantic error maps to its AMQP
	// reply code through the single shared typed table (replaces both the
	// two hand-rolled errors.Is branches and the transitional text
	// match; the broker now returns typed sentinels for all of these).
	if code, text, ok := brokerErrorReply(err); ok {
		return s.channelError(rt.conn, fc.channel, code, text, fc.classID, fc.methodID)
	}
	if errors.Is(err, interfaces.ErrTransactionNotActive) || errors.Is(err, interfaces.ErrTransactionNotFound) {
		return s.channelError(rt.conn, fc.channel, amqperrors.PreconditionFailed,
			"PRECONDITION_FAILED - channel is not transactional", fc.classID, fc.methodID)
	}
	var ae *amqperrors.AMQPError
	if errors.As(err, &ae) {
		code := uint16(ae.Code)
		if isSoftCode(code) {
			return s.channelError(rt.conn, fc.channel, code, ae.Message, fc.classID, fc.methodID)
		}
		return s.connectionError(rt.conn, code, ae.Message, fc.classID, fc.methodID)
	}
	// Default: internal_error is a hard (connection) error, matching RabbitMQ.
	// Strictly better than the previous bare EOF.
	return s.connectionError(rt.conn, amqperrors.InternalError,
		"INTERNAL_ERROR - "+err.Error(), fc.classID, fc.methodID)
}

// discardWhileClosing implements AMQP 0-9-1 §2.3.5.2/§4.7: after sending
// close, the sender discards everything except close / close-ok.
func (s *Server) discardWhileClosing(rt *connRuntime, f *protocol.Frame) bool {
	cls, mth, isMethod := methodIDs(f)
	if rt.connClosing.Load() {
		return !(isMethod && f.Channel == 0 && cls == 10 && (mth == 50 || mth == 51))
	}
	if f.Channel != 0 && rt.isChannelClosing(f.Channel) {
		return !(isMethod && cls == 20 && (mth == 40 || mth == 41))
	}
	return false
}

// handleFrameError is the central error path for processFrames and
// ackProcessor. It returns fatal=true when the calling loop must exit.
// onProcessor=true only when called from processFrames (safe to tear a channel
// down; the ack processor must not).
func (s *Server) handleFrameError(rt *connRuntime, fc frameCtx, err error, onProcessor bool) (fatal bool) {
	if errors.Is(err, errClientRequestedClose) || errors.Is(err, errCloseOKReceived) {
		rt.conn.Closed.Store(true)
		return true
	}
	if isConnIOError(err) {
		// Never try to send a close frame on a dead socket.
		rt.conn.Closed.Store(true)
		_ = rt.conn.Conn.Close()
		return true
	}
	classified := s.classify(rt, fc, err)
	switch e := classified.(type) {
	case *ChannelError:
		if onProcessor {
			// Stop channel activity immediately: consumers are unregistered,
			// unacked deliveries are requeued, and transaction/publish state is
			// released. Keep the channel identity registered while channel.close
			// is awaiting the peer's close/close-ok so the management view can
			// truthfully expose state=closing. The handshake completion performs
			// the final registry/count removal.
			s.releaseChannelResources(rt.conn, fc.channel)
		}
		if s.MetricsCollector != nil {
			s.MetricsCollector.RecordChannelError(strconv.Itoa(int(e.Code)))
		}
		return false
	case *ConnectionError:
		if s.MetricsCollector != nil {
			s.MetricsCollector.RecordConnectionError(strconv.Itoa(int(e.Code)))
		}
		// Keep looping so the client close-ok can be received; the closing
		// gate discards everything else and the close timer bounds it.
		return false
	}
	return false
}
