package mqtt

import (
	"bufio"
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"math"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/maxpert/amqp-go/server"
)

// Authenticator validates MQTT client credentials and enforces per-topic ACLs.
// Satisfied directly by *auth.RaftAuthenticator.
type Authenticator interface {
	Authenticate(username, password string) (*interfaces.User, error)
	AuthorizeMQTT(username, clientID, action, topic string, qos uint8, retain bool) bool
}

// BridgePublisher receives MQTT-origin publishes for an optional protocol
// bridge. AMQP-origin bridge ingress deliberately bypasses this hook.
type BridgePublisher interface {
	PublishMQTT(topic string, payload []byte, qos uint8, retain bool) error
}

// Config configures an MQTT Server.
type Config struct {
	Address       string
	TLSConfig     *tls.Config
	MaxPacketSize int
	// Prefetch bounds a session queue's unacknowledged QoS 1 deliveries
	// (RabbitMQ's mqtt.prefetch); the client's Receive Maximum lowers it.
	Prefetch        int
	KeepAliveGrace  float64
	ConnectTimeout  time.Duration
	WriteTimeout    time.Duration
	Authenticator   Authenticator
	PersistentStore PersistentSessionStore
	// ForwardLive sends a publish, with the RETAIN flag it was published
	// with, to the listed peer nodes for their live deliveries and returns
	// the deliveries they report.
	ForwardLive     func(nodes []uint64, topic string, payload []byte, qos byte, retain bool, properties Properties, shared []SharedTarget) int
	BridgePublisher BridgePublisher
	Now             func() time.Time
}

func (c *Config) withDefaults() Config {
	out := *c
	if out.Address == "" {
		out.Address = ":1883"
	}
	if out.MaxPacketSize <= 0 {
		out.MaxPacketSize = DefaultMaxPacketSize
	}
	if out.Prefetch <= 0 {
		out.Prefetch = DefaultPrefetch
	}
	if out.KeepAliveGrace <= 0 {
		out.KeepAliveGrace = 1.5
	}
	if out.ConnectTimeout <= 0 {
		out.ConnectTimeout = 10 * time.Second
	}
	if out.WriteTimeout <= 0 {
		out.WriteTimeout = 10 * time.Second
	}
	if out.Now == nil {
		out.Now = time.Now
	}
	return out
}

const (
	// preAuthMaxPacketSize caps the initial CONNECT frame before authentication
	// to prevent pre-auth memory amplification attacks.
	preAuthMaxPacketSize = 64 << 10

	// defaultOutboxSize bounds per-session queued outbound PUBLISH packets so slow
	// consumers cannot block route() or cause cross-client deadlocks. A
	// session's outbox holds this many plus its queue window.
	defaultOutboxSize = 256
)

type willMessage struct {
	Topic      string
	Payload    []byte
	QoS        byte
	Retain     bool
	Properties Properties
}

func willToRecord(w *willMessage, username string) *clustermqtt.WillRecord {
	if w == nil {
		return nil
	}
	rec := &clustermqtt.WillRecord{
		Username: username,
		Topic:    w.Topic, Payload: append([]byte(nil), w.Payload...), QoS: w.QoS, Retain: w.Retain,
		ContentType: w.Properties.ContentType, ResponseTopic: w.Properties.ResponseTopic,
		CorrelationData: append([]byte(nil), w.Properties.CorrelationData...),
	}
	if w.Properties.MessageExpiryInterval != nil {
		rec.MessageExpirySec = *w.Properties.MessageExpiryInterval
		rec.HasMessageExpiry = true
	}
	if len(w.Properties.UserProperties) > 0 {
		rec.UserProperties = make([]clustermqtt.WillUserProperty, len(w.Properties.UserProperties))
		for i, property := range w.Properties.UserProperties {
			rec.UserProperties[i] = clustermqtt.WillUserProperty{Key: property.Key, Value: property.Value}
		}
	}
	if w.Properties.WillDelayInterval != nil {
		rec.DelayIntervalSec = *w.Properties.WillDelayInterval
	}
	if w.Properties.PayloadFormatIndicator != nil {
		rec.PayloadFormat = *w.Properties.PayloadFormatIndicator
		rec.HasPayloadFormat = true
	}
	return rec
}

func willFromRecord(w *clustermqtt.WillRecord) *willMessage {
	if w == nil {
		return nil
	}
	props := Properties{
		ContentType: w.ContentType, ResponseTopic: w.ResponseTopic,
		CorrelationData: append([]byte(nil), w.CorrelationData...),
	}
	if w.DelayIntervalSec != 0 {
		delay := w.DelayIntervalSec
		props.WillDelayInterval = &delay
	}
	if w.HasPayloadFormat {
		format := w.PayloadFormat
		props.PayloadFormatIndicator = &format
	}
	if w.HasMessageExpiry {
		expiry := w.MessageExpirySec
		props.MessageExpiryInterval = &expiry
	}
	if len(w.UserProperties) > 0 {
		props.UserProperties = make([]UserProperty, len(w.UserProperties))
		for i, property := range w.UserProperties {
			props.UserProperties[i] = UserProperty{Key: property.Key, Value: property.Value}
		}
	}
	return &willMessage{
		Topic: w.Topic, Payload: append([]byte(nil), w.Payload...), QoS: w.QoS,
		Retain: w.Retain, Properties: props,
	}
}

type clientSession struct {
	conn            net.Conn
	reader          *bufio.Reader
	writeMu         sync.Mutex
	lane            []byte // spare control lane, owned by writeMu's holder
	writeTimeout    time.Duration
	protocolLevel   byte
	clientID        string
	username        string
	epoch           uint64
	claimEpoch      uint64
	queueGeneration uint64
	sessionExpiryNS int64
	keepAlive       uint16
	receiveMaximum  uint16
	connectedAt     time.Time
	will            *willMessage

	suppressWill atomic.Bool

	subMu         sync.Mutex
	closed        bool
	subscriptions map[string]SubscriptionOptions

	outbox      *publishOutbox
	vectored    bool // TCP: a large payload is written with writev
	done        chan struct{}
	ready       chan struct{}
	readyOnce   sync.Once
	deliveryMu  sync.Mutex
	offlineWork atomic.Uint32
	offlineMore bool                     // guarded by deliveryMu
	offlinePush *server.ClusterQueuePush // guarded by deliveryMu
	// priorRelease is set when a resumed session's prior connection was
	// connected: its push session must release before this one opens.
	priorRelease bool // guarded by deliveryMu
	closeOnce    sync.Once
	writerWg     sync.WaitGroup

	pktID        atomic.Uint32
	qos2Sequence atomic.Uint64

	// Inbound QoS 2 packet IDs awaiting PUBREL (read-loop owned).
	qos2Inbound map[uint16]struct{}

	// Outbound in-flight packet IDs (shared between publishers and read loop).
	inflightMu        sync.Mutex
	inflightQoS1      map[uint16]struct{}
	inflightQoS2      map[uint16]struct{}
	inflightQoS2Rel   map[uint16]struct{}
	durableQoS2       map[uint16]struct{}
	qos2Sent          map[uint16]struct{}
	pendingQoS2       []pendingQoS2Delivery
	pendingLiveCount  int
	pendingLiveBytes  int
	offlineDeliveries map[uint16]offlineDelivery
	offlineAcks       []uint16
	// offlineQoS0 are the session queue's QoS 0 deliveries claimed and not yet
	// settled; offlineQoS0Sent those of them the writer has written. QoS 0 is
	// consumed without acknowledgement (RabbitMQ no_ack), so writing one
	// settles it, and an unwritten one goes back to the queue with the rest.
	offlineQoS0     map[uint64]struct{}
	offlineQoS0Sent []uint64
	// offlineWritten wakes the session's settlement worker after the writer
	// adds to offlineQoS0Sent.
	offlineWritten func()
	ingress        *mqttIngressReader // read-loop owned; started lazily for durable QoS 1 ingress
	pacer          publishPacer
	published      atomic.Uint64 // PUBLISH packets read and handled
}

type offlineDelivery struct {
	queueGeneration uint64
	deliveryID      uint64
	packetID        uint16
	ackQueued       bool
	dup             bool
}

type pendingQoS2Delivery struct {
	record    clustermqtt.QoS2OutgoingRecord
	packet    *PublishPacket
	filters   []string
	expiresAt int64
	bytes     int
	dup       bool
}

func publishMemoryBytes(pkt *PublishPacket) int {
	if pkt == nil {
		return 0
	}
	n := len(pkt.Topic) + len(pkt.Payload) + len(pkt.Properties.ContentType) +
		len(pkt.Properties.ResponseTopic) + len(pkt.Properties.CorrelationData)
	for _, property := range pkt.Properties.UserProperties {
		n += len(property.Key) + len(property.Value)
	}
	return n
}

func (c *clientSession) nextPacketID() uint16 {
	for {
		v := uint16(c.pktID.Add(1))
		if v != 0 {
			return v
		}
	}
}

func (c *clientSession) reservePacketID(qos byte) uint16 {
	c.inflightMu.Lock()
	defer c.inflightMu.Unlock()
	for attempts := 0; attempts < 65535; attempts++ {
		packetID := c.nextPacketID()
		_, used1 := c.inflightQoS1[packetID]
		_, used2 := c.inflightQoS2[packetID]
		_, usedRel := c.inflightQoS2Rel[packetID]
		if used1 || used2 || usedRel {
			continue
		}
		if qos == 1 {
			c.inflightQoS1[packetID] = struct{}{}
		} else {
			c.inflightQoS2[packetID] = struct{}{}
		}
		return packetID
	}
	return 0
}

// reserveQoS1PacketID reserves an identity selected by durable queue metadata.
// Unlike reservePacketID it must not substitute another value: a requeued
// PUBLISH has to retain its original MQTT Packet Identifier.
func (c *clientSession) reserveQoS1PacketID(packetID uint16) bool {
	if packetID == 0 {
		return false
	}
	c.inflightMu.Lock()
	defer c.inflightMu.Unlock()
	if _, used := c.inflightQoS1[packetID]; used {
		return false
	}
	if _, used := c.inflightQoS2[packetID]; used {
		return false
	}
	if _, used := c.inflightQoS2Rel[packetID]; used {
		return false
	}
	c.inflightQoS1[packetID] = struct{}{}
	return true
}

// durableQoS1PacketID folds the queue's stable, non-zero MessageID into the
// complete MQTT Packet Identifier space. A wrap collision is held until the
// current owner settles; choosing a different free ID would lose replay
// identity if that owner were acknowledged before the next reconnect.
func durableQoS1PacketID(messageID uint64) uint16 {
	if messageID == 0 {
		return 0
	}
	return uint16((messageID-1)%uint64(^uint16(0))) + 1
}

var errDurablePacketIDInUse = errors.New("mqtt: durable packet ID is still in use")

func (c *clientSession) writePacket(pkt Packet) error {
	raw, err := EncodePacket(pkt, c.protocolLevel)
	if err != nil {
		return err
	}
	return c.writePackets(raw)
}

// writePackets writes a reply. It never waits for the socket's holder: a
// writer blocked on a client that is not reading would stop the reader too,
// and a client that reads only between its own writes would then never read
// again. So while the socket is held, raw joins the outbox's control lane and
// the holder writes it next, in order; a write error closes the session from
// the writer.
func (c *clientSession) writePackets(raw []byte) error {
	if !c.writeMu.TryLock() {
		c.outbox.pushControl(raw)
		return nil
	}
	defer c.writeMu.Unlock()
	return c.writeHeld(raw)
}

// writeFinal writes pkt, waiting for the socket, before the session closes.
func (c *clientSession) writeFinal(pkt Packet) error {
	raw, err := EncodePacket(pkt, c.protocolLevel)
	if err != nil {
		return err
	}
	return c.writeSocket(raw)
}

// writeSocket waits for the socket and writes raw behind any queued replies.
func (c *clientSession) writeSocket(raw []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.writeHeld(raw)
}

// writeHeld writes the queued replies, then raw; the caller holds writeMu.
func (c *clientSession) writeHeld(raw []byte) error {
	if c.writeTimeout > 0 {
		_ = c.conn.SetWriteDeadline(time.Now().Add(c.writeTimeout))
	}
	c.lane = c.outbox.takeControl(c.lane[:0])
	if len(c.lane) > 0 {
		if _, err := c.conn.Write(c.lane); err != nil {
			return err
		}
	}
	if len(raw) == 0 {
		return nil
	}
	_, err := c.conn.Write(raw)
	return err
}

func (c *clientSession) markReady() {
	c.readyOnce.Do(func() { close(c.ready) })
}

func (c *clientSession) awaitReady() error {
	select {
	case <-c.ready:
		return nil
	case <-c.done:
		return errors.New("mqtt: session closed before it became ready")
	}
}

// writevPayloadBytes is the PUBLISH payload size from which the writer sends
// the payload from the message's own buffer instead of copying it into the
// encoded packet, as AMQP's writer does from 32 KiB.
const writevPayloadBytes = 32 << 10

// coalesceBytes bounds the packets the writer merges into one write.
const coalesceBytes = 32 << 10

func (c *clientSession) startWriter() {
	c.writerWg.Add(1)
	go func() {
		defer c.writerWg.Done()
		var pending []*PublishPacket
		var batch []byte
		for {
			select {
			case <-c.done:
				return
			case <-c.outbox.signal:
			}
			pending = c.outbox.takeAll(pending)
			var err error
			var written int
			if len(pending) == 0 {
				// Woken for queued replies alone.
				err = c.writeSocket(nil)
			} else {
				batch, written, err = c.writeQueued(pending, batch[:0])
			}
			c.settleWrittenQoS0(pending[:written])
			clear(pending)
			pending = pending[:0]
			if err != nil {
				c.close()
				return
			}
		}
	}()
}

// settleWrittenQoS0 hands the session-queue QoS 0 deliveries among written
// packets to the settlement worker.
func (c *clientSession) settleWrittenQoS0(written []*PublishPacket) {
	first := slices.IndexFunc(written, func(pkt *PublishPacket) bool { return pkt.offlineQoS0 != 0 })
	if first < 0 {
		// Live traffic: no lock on the fan-out path.
		return
	}
	c.inflightMu.Lock()
	for _, pkt := range written[first:] {
		if pkt.offlineQoS0 != 0 {
			c.offlineQoS0Sent = append(c.offlineQoS0Sent, pkt.offlineQoS0)
		}
	}
	c.inflightMu.Unlock()
	c.offlineWritten()
}

// writeQueued writes packets in order and returns batch for reuse with the
// number of packets written before any error. Small packets are coalesced
// into writes of up to coalesceBytes; a packet written alone is written
// without a batch copy, so the common single-packet path keeps its latency.
// On TCP a large payload is written with writev behind its header and any
// coalesced packets, so its bytes are never copied in user space.
func (c *clientSession) writeQueued(packets []*PublishPacket, batch []byte) ([]byte, int, error) {
	written := 0
	for i, pkt := range packets {
		if c.vectored && len(pkt.Payload) >= writevPayloadBytes {
			head, err := encodePublishPacket(pkt, c.protocolLevel, false)
			if err == nil {
				err = c.writeBuffers(net.Buffers{batch, head, pkt.Payload})
			}
			batch = batch[:0]
			if err != nil {
				return batch, written, err
			}
			written = i + 1
			continue
		}
		raw, err := EncodePacket(pkt, c.protocolLevel)
		if err != nil {
			return batch, written, err
		}
		if len(batch) > 0 && len(batch)+len(raw) > coalesceBytes {
			if err := c.writeSocket(batch); err != nil {
				return batch, written, err
			}
			batch = batch[:0]
			written = i
		}
		if len(batch) == 0 && (i == len(packets)-1 || len(raw) >= coalesceBytes) {
			if err := c.writeSocket(raw); err != nil {
				return batch, written, err
			}
			written = i + 1
			continue
		}
		batch = append(batch, raw...)
	}
	if len(batch) > 0 {
		if err := c.writeSocket(batch); err != nil {
			return batch, written, err
		}
	}
	return batch, len(packets), nil
}

// writeBuffers waits for the socket and writes buffers behind any queued
// replies.
func (c *clientSession) writeBuffers(buffers net.Buffers) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if err := c.writeHeld(nil); err != nil {
		return err
	}
	_, err := buffers.WriteTo(c.conn)
	return err
}

func (c *clientSession) close() {
	c.closeOnce.Do(func() {
		close(c.done)
	})
	_ = c.conn.Close()
}

func (c *clientSession) enqueuePublish(pkt *PublishPacket) error {
	select {
	case <-c.done:
		return net.ErrClosed
	default:
	}

	if c.outbox.push(pkt) {
		return nil
	}
	// Outbox full: drop live QoS 0, or disconnect the slow consumer for QoS 1/2
	// and a session queue's QoS 0, which stays in the queue.
	if pkt.QoS == 0 && pkt.offlineQoS0 == 0 {
		return nil
	}
	c.close()
	return errors.New("mqtt: client outbox full")
}

// subscribe records filter with opts. unchanged reports that the session
// already had filter with exactly these options, which Retain Handling 1
// reads as not a new subscription.
func (c *clientSession) subscribe(trie *TopicTrie, filter string, opts SubscriptionOptions) (ok, unchanged bool) {
	c.subMu.Lock()
	defer c.subMu.Unlock()
	if c.closed {
		return false, false
	}
	prev, had := c.subscriptions[filter]
	trie.Subscribe(c.clientID, filter, opts)
	c.subscriptions[filter] = opts
	return true, had && prev == opts
}

// stamp sets RETAIN and the Subscription Identifiers of a routed PUBLISH as
// it leaves for the client, from the session's subscriptions at that moment,
// as RabbitMQ 4.4 does at delivery (rabbit_mqtt_processor.erl
// maybe_publish_to_client/4 :2193-2205, maybe_add_subscription_ids/3 :2229,
// retain/3 :2247). filters are the session's filters that matched at routing
// (binding_keys, matched_topic_filters_v5/2 :2219); an MQTT 3.1.1
// subscription has neither option, so RETAIN 0 and no identifiers. pkt.Retain
// holds the published flag on entry. nil filters is a message that was not
// routed (a retained message replay), sent as built.
func (c *clientSession) stamp(pkt *PublishPacket, filters []string) {
	if filters == nil {
		return
	}
	rap := false
	var ids []uint32
	c.subMu.Lock()
	for _, f := range filters {
		o := c.subscriptions[f]
		rap = rap || o.RetainAsPublished
		if o.ID != 0 {
			ids = append(ids, o.ID)
		}
	}
	c.subMu.Unlock()
	pkt.Retain = pkt.Retain && rap
	pkt.Properties.SubscriptionIdentifiers = ids
}

func (c *clientSession) unsubscribe(trie *TopicTrie, filter string) (existed, ok bool) {
	c.subMu.Lock()
	defer c.subMu.Unlock()
	if c.closed {
		return false, false
	}
	existed = trie.Unsubscribe(c.clientID, filter)
	delete(c.subscriptions, filter)
	return existed, true
}

func (c *clientSession) unsubscribeAll(trie *TopicTrie) {
	c.subMu.Lock()
	if c.closed {
		c.subMu.Unlock()
		return
	}
	c.closed = true
	filters := make([]string, 0, len(c.subscriptions))
	for f := range c.subscriptions {
		filters = append(filters, f)
	}
	clear(c.subscriptions)
	c.subMu.Unlock()

	for _, f := range filters {
		trie.Unsubscribe(c.clientID, f)
	}
}

// ClientView is a read-only snapshot of a connected MQTT client session.
type ClientView struct {
	ClientID      string
	Username      string
	ProtocolLevel byte
	KeepAlive     uint16
	RemoteAddr    string
	ConnectedAt   time.Time
	Subscriptions []string
	// Flow is set while credit flow holds the client's reader: RabbitMQ
	// reports such a connection in state flow.
	Flow bool
	// Published counts the PUBLISH packets the session has read and handled,
	// RabbitMQ's publish count for the connection.
	Published uint64
}

type scheduledWill struct {
	epoch  uint64
	cancel chan struct{}
}

// Server is a standalone MQTT 3.1.1 and 5.0 TCP/TLS broker server.
type Server struct {
	cfg      Config
	trie     *TopicTrie
	retained *RetainedStore

	lnMu          sync.Mutex
	listener      net.Listener
	closed        atomic.Bool
	expiryStarted atomic.Bool
	stopCh        chan struct{}

	clientsMu sync.RWMutex
	clients   map[string]*clientSession
	conns     map[net.Conn]struct{}

	ephMu   sync.RWMutex
	ephSubs map[uint64]*LiveSubscription
	ephSeq  atomic.Uint64
	// liveDropped counts QoS 0 messages live subscribers dropped under
	// RabbitMQ's mailbox_soft_limit rule.
	liveDropped atomic.Uint64
	// ephFlagMu serializes syncEphemeralFlag; ephFlagged is the replicated
	// flag as this node last committed it.
	ephFlagMu  sync.Mutex
	ephFlagged bool

	clientSeq atomic.Uint64
	wg        sync.WaitGroup

	willMu     sync.Mutex
	willTimers map[string]scheduledWill

	bridgeMu        sync.RWMutex
	bridgePublisher BridgePublisher

	// paceLiveness overrides publisherPaceLiveness when set.
	paceLiveness time.Duration
}

func (s *Server) storeContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 5*time.Second)
}

// NewServer creates a new MQTT Server with the given configuration.
func NewServer(cfg Config) *Server {
	s := &Server{
		cfg:             cfg.withDefaults(),
		trie:            NewTopicTrie(),
		retained:        NewRetainedStore(),
		clients:         make(map[string]*clientSession),
		conns:           make(map[net.Conn]struct{}),
		ephSubs:         make(map[uint64]*LiveSubscription),
		willTimers:      make(map[string]scheduledWill),
		stopCh:          make(chan struct{}),
		bridgePublisher: cfg.BridgePublisher,
	}
	if provider, ok := cfg.PersistentStore.(interface{ RetainedStore() *RetainedStore }); ok {
		if retained := provider.RetainedStore(); retained != nil {
			s.retained = retained
		}
	}
	return s
}

// SetBridgePublisher installs the optional egress hook during server startup,
// before any clients are accepted.
func (s *Server) SetBridgePublisher(publisher BridgePublisher) {
	s.bridgeMu.Lock()
	s.bridgePublisher = publisher
	s.bridgeMu.Unlock()
}

func (s *Server) startExpiryLoop() {
	if s.cfg.PersistentStore == nil || !s.expiryStarted.CompareAndSwap(false, true) {
		return
	}
	expire := s.cfg.PersistentStore.Expire
	if store, ok := s.cfg.PersistentStore.(interface {
		ExpireDue(context.Context, int64) (uint32, uint32, error)
	}); ok {
		expire = store.ExpireDue
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-s.stopCh:
				return
			case now := <-ticker.C:
				ctx, cancel := s.storeContext()
				_, _, _ = expire(ctx, now.UnixNano())
				cancel()
			}
		}
	}()
}

// Start binds the configured TCP/TLS address and begins accepting MQTT clients
// in a background goroutine.
func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.cfg.Address)
	if err != nil {
		return fmt.Errorf("mqtt: listen %s: %w", s.cfg.Address, err)
	}
	if s.cfg.TLSConfig != nil {
		ln = tls.NewListener(ln, s.cfg.TLSConfig)
	}

	s.lnMu.Lock()
	s.listener = ln
	s.lnMu.Unlock()
	s.startExpiryLoop()

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		_ = s.acceptLoop(ln)
	}()
	return nil
}

// Serve accepts incoming connections on ln until Stop/Close is called.
func (s *Server) Serve(ln net.Listener) error {
	s.lnMu.Lock()
	s.listener = ln
	s.lnMu.Unlock()
	s.startExpiryLoop()
	return s.acceptLoop(ln)
}

func (s *Server) acceptLoop(ln net.Listener) error {
	for {
		conn, err := ln.Accept()
		if err != nil {
			if s.closed.Load() || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			s.handleConn(c)
		}(conn)
	}
}

// Addr returns the listening address, or nil if not started.
func (s *Server) Addr() net.Addr {
	s.lnMu.Lock()
	defer s.lnMu.Unlock()
	if s.listener == nil {
		return nil
	}
	return s.listener.Addr()
}

// Stop gracefully stops the server, disconnecting all active clients without firing LWTs.
func (s *Server) Stop() error {
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}
	close(s.stopCh)

	s.lnMu.Lock()
	ln := s.listener
	s.lnMu.Unlock()

	var err error
	if ln != nil {
		err = ln.Close()
	}

	s.clientsMu.Lock()
	active := make([]*clientSession, 0, len(s.clients))
	for _, c := range s.clients {
		active = append(active, c)
	}
	conns := make([]net.Conn, 0, len(s.conns))
	for conn := range s.conns {
		conns = append(conns, conn)
	}
	s.clientsMu.Unlock()

	for _, c := range active {
		c.suppressWill.Store(true)
		c.close()
	}
	for _, conn := range conns {
		_ = conn.Close()
	}

	s.ephMu.Lock()
	for id, sub := range s.ephSubs {
		delete(s.ephSubs, id)
		sub.close()
	}
	s.ephMu.Unlock()

	s.wg.Wait()
	return err
}

// ServeConn serves a single pre-accepted connection (e.g. an upgraded
// WebSocket net.Conn) using the broker's MQTT protocol loop.
func (s *Server) ServeConn(conn net.Conn) {
	s.clientsMu.Lock()
	if s.closed.Load() {
		s.clientsMu.Unlock()
		_ = conn.Close()
		return
	}
	s.wg.Add(1)
	s.clientsMu.Unlock()

	defer s.wg.Done()
	s.handleConn(conn)
}

// Close is an alias for Stop.
func (s *Server) Close() error {
	return s.Stop()
}

// KickClient forcefully disconnects a live client by clientID. It returns true
// if the client was connected.
func (s *Server) KickClient(clientID string) bool {
	s.clientsMu.RLock()
	c, ok := s.clients[clientID]
	s.clientsMu.RUnlock()
	if !ok {
		return false
	}
	c.kick()
	return true
}

// KickUser disconnects every connection authenticated as username.
func (s *Server) KickUser(username string) {
	s.clientsMu.RLock()
	var sessions []*clientSession
	for _, session := range s.clients {
		if session.username == username {
			sessions = append(sessions, session)
		}
	}
	s.clientsMu.RUnlock()
	for _, session := range sessions {
		session.kick()
	}
}

func (c *clientSession) kick() {
	c.suppressWill.Store(true)
	if c.protocolLevel == ProtocolMQTT50 {
		_ = c.writeFinal(&DisconnectPacket{ReasonCode: ReasonAdministrativeAction})
	}
	c.close()
}

// ClientCount returns the number of currently connected clients.
func (s *Server) ClientCount() int {
	s.clientsMu.RLock()
	defer s.clientsMu.RUnlock()
	return len(s.clients)
}

// Retained returns the broker's retained message store.
func (s *Server) Retained() *RetainedStore {
	return s.retained
}

// RetainedStore returns the broker's retained message store.
func (s *Server) RetainedStore() *RetainedStore {
	return s.retained
}

// ClientViews returns a deterministic snapshot of all currently connected MQTT
// clients, sorted by ClientID.
func (s *Server) ClientViews() []ClientView {
	s.clientsMu.RLock()
	out := make([]ClientView, 0, len(s.clients))
	for _, c := range s.clients {
		c.subMu.Lock()
		subs := make([]string, 0, len(c.subscriptions))
		for f := range c.subscriptions {
			subs = append(subs, f)
		}
		c.subMu.Unlock()
		slices.Sort(subs)

		remote := ""
		if c.conn != nil && c.conn.RemoteAddr() != nil {
			remote = c.conn.RemoteAddr().String()
		}
		out = append(out, ClientView{
			ClientID:      c.clientID,
			Username:      c.username,
			ProtocolLevel: c.protocolLevel,
			KeepAlive:     c.keepAlive,
			RemoteAddr:    remote,
			ConnectedAt:   c.connectedAt,
			Subscriptions: subs,
			Flow:          c.pacer.flow.Load(),
			Published:     c.published.Load(),
		})
	}
	s.clientsMu.RUnlock()

	slices.SortFunc(out, func(a, b ClientView) int {
		return cmp.Compare(a.ClientID, b.ClientID)
	})
	return out
}

// PublishInternal publishes a message from an in-process producer directly
// into the MQTT broker, updating
// the retained store if retain is true and routing to all matching MQTT and
// ephemeral subscribers. It returns the number of matched deliveries.
func (s *Server) PublishInternal(topic string, payload []byte, qos uint8, retain bool) int {
	delivered, _ := s.PublishInternalResult(topic, payload, qos, retain)
	return delivered
}

// PublishInternalResult is PublishInternal with bridge and routing failures
// returned to callers such as the HTTP data plane.
func (s *Server) PublishInternalResult(topic string, payload []byte, qos uint8, retain bool) (int, error) {
	if !IsValidTopicName(topic) || qos > 2 {
		return 0, errors.New("mqtt: invalid internal publish")
	}
	cp := append([]byte(nil), payload...)
	if !s.applyRetain(topic, cp, qos, retain, &Properties{}) {
		return 0, errors.New("mqtt: failed to update retained message")
	}
	return s.publishOrigin(topic, cp, qos, retain, Properties{}, true, "")
}

// PublishBridgeIngress publishes an AMQP-origin message through normal local
// and clustered MQTT routing while suppressing the MQTT-to-AMQP egress hook.
func (s *Server) PublishBridgeIngress(topic string, payload []byte, qos uint8, retain bool) (int, error) {
	if !IsValidTopicName(topic) || qos > 2 {
		return 0, errors.New("mqtt: invalid bridge ingress publish")
	}
	cp := append([]byte(nil), payload...)
	if !s.applyRetain(topic, cp, qos, retain, &Properties{}) {
		return 0, errors.New("mqtt: failed to update retained message")
	}
	return s.publishOrigin(topic, cp, qos, retain, Properties{}, false, "")
}

//nolint:gocritic // Properties are a publish snapshot and must not change during routing.
func (s *Server) publishOrigin(
	topic string,
	payload []byte,
	qos uint8,
	retain bool,
	props Properties,
	mqttOrigin bool,
	publisher string,
) (int, error) {
	return s.publishOriginWithBatch(topic, payload, qos, retain, &props, mqttOrigin, publisher, nil)
}

func (s *Server) publishOriginWithBatch(
	topic string,
	payload []byte,
	qos uint8,
	retain bool,
	props *Properties,
	mqttOrigin bool,
	publisher string,
	batch *mqttPublishBatch,
) (int, error) {
	s.bridgeMu.RLock()
	bridgePublisher := s.bridgePublisher
	s.bridgeMu.RUnlock()
	if mqttOrigin && bridgePublisher != nil {
		if err := bridgePublisher.PublishMQTT(topic, payload, qos, retain); err != nil {
			return 0, err
		}
	}
	return s.routeWithPublishBatch(topic, payload, qos, props, origin{publisher: publisher, retain: retain}, batch)
}

// SubscribeEphemeral registers an in-process subscriber for live publishes
// matching filter (e.g. for HTTP SSE streaming). It returns the subscriber's
// queue and an idempotent unsubscribe function that unregisters and closes it.
func (s *Server) SubscribeEphemeral(filter string) (*LiveSubscription, func(), error) {
	if !IsValidTopicFilter(filter) {
		return nil, nil, fmt.Errorf("mqtt: invalid topic filter %q", filter)
	}
	id := s.ephSeq.Add(1)
	sub := newLiveSubscription(filter, &s.liveDropped)

	s.ephMu.Lock()
	if s.closed.Load() {
		s.ephMu.Unlock()
		sub.close()
		return sub, func() {}, nil
	}
	s.ephSubs[id] = sub
	s.ephMu.Unlock()

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			s.ephMu.Lock()
			delete(s.ephSubs, id)
			s.ephMu.Unlock()
			sub.close()
			// A flag left set costs forwards and nothing else; the next
			// transition commits the current state.
			_ = s.syncEphemeralFlag(false)
		})
	}
	if err := s.syncEphemeralFlag(false); err != nil {
		cancel()
		return nil, nil, fmt.Errorf("mqtt: announce ephemeral subscriber: %w", err)
	}
	return sub, cancel, nil
}

// syncEphemeralFlag commits this node's replicated "has ephemeral
// subscribers" flag when it differs from the local state, or always when
// force is set. Other nodes forward every publish to a flagged node.
func (s *Server) syncEphemeralFlag(force bool) error {
	if s.cfg.PersistentStore == nil {
		return nil
	}
	s.ephFlagMu.Lock()
	defer s.ephFlagMu.Unlock()
	s.ephMu.RLock()
	want := len(s.ephSubs) > 0
	s.ephMu.RUnlock()
	if want == s.ephFlagged && !force {
		return nil
	}
	ctx, cancel := s.storeContext()
	defer cancel()
	if err := s.cfg.PersistentStore.SetEphemeral(ctx, want); err != nil {
		return err
	}
	s.ephFlagged = want
	return nil
}

// Trie returns the broker's subscription topic trie.
func (s *Server) Trie() *TopicTrie {
	return s.trie
}

func (s *Server) handleConn(conn net.Conn) {
	s.clientsMu.Lock()
	if s.closed.Load() {
		s.clientsMu.Unlock()
		_ = conn.Close()
		return
	}
	s.conns[conn] = struct{}{}
	s.clientsMu.Unlock()

	defer func() {
		s.clientsMu.Lock()
		delete(s.conns, conn)
		s.clientsMu.Unlock()
		_ = conn.Close()
	}()

	br := bufio.NewReaderSize(conn, 8*1024)
	if s.cfg.ConnectTimeout > 0 {
		_ = conn.SetReadDeadline(time.Now().Add(s.cfg.ConnectTimeout))
	}

	connectMax := min(s.cfg.MaxPacketSize, preAuthMaxPacketSize)
	firstPkt, err := ReadPacket(br, ProtocolMQTT311, connectMax)
	if err != nil {
		return
	}
	connectPkt, ok := firstPkt.(*ConnectPacket)
	if !ok {
		return
	}

	// Validate protocol name and level.
	if connectPkt.ProtocolName != "MQTT" || (connectPkt.ProtocolLevel != ProtocolMQTT311 && connectPkt.ProtocolLevel != ProtocolMQTT50) {
		level := ProtocolMQTT311
		rc := ConnAckUnacceptableProtocol
		if connectPkt.ProtocolLevel == ProtocolMQTT50 {
			level = ProtocolMQTT50
			rc = ReasonUnsupportedProtocolVersion
		}
		_ = WritePacket(conn, &ConnAckPacket{ReasonCode: rc}, level)
		return
	}
	level := connectPkt.ProtocolLevel

	// No enhanced authentication: like RabbitMQ 4.4
	// (rabbit_mqtt_processor:check_extended_auth/1), refuse any
	// Authentication Method with Bad authentication method before the
	// client identifier or credentials are looked at.
	if connectPkt.AuthenticationMethod != nil {
		_ = WritePacket(conn, &ConnAckPacket{ReasonCode: ReasonBadAuthenticationMethod}, level)
		return
	}

	// Validate or assign ClientID.
	clientID := connectPkt.ClientID
	assignedClientID := ""
	if clientID == "" {
		if level == ProtocolMQTT311 && !connectPkt.CleanStart {
			_ = WritePacket(conn, &ConnAckPacket{ReasonCode: ConnAckIdentifierRejected}, level)
			return
		}
		clientID = fmt.Sprintf("sq-%d", s.clientSeq.Add(1))
		assignedClientID = clientID
	}

	// Validate WillTopic if present.
	if connectPkt.WillFlag && !IsValidTopicName(connectPkt.WillTopic) {
		rc := ConnAckNotAuthorized
		if level == ProtocolMQTT50 {
			rc = ReasonTopicNameInvalid
		}
		_ = WritePacket(conn, &ConnAckPacket{ReasonCode: rc}, level)
		return
	}

	// Authenticate credentials if Authenticator is configured.
	if s.cfg.Authenticator != nil {
		if !connectPkt.UsernameFlag {
			rc := ConnAckBadUsernameOrPass
			if level == ProtocolMQTT50 {
				rc = ReasonBadUserNameOrPassword
			}
			_ = WritePacket(conn, &ConnAckPacket{ReasonCode: rc}, level)
			return
		}
		if _, err := s.cfg.Authenticator.Authenticate(connectPkt.Username, string(connectPkt.Password)); err != nil {
			rc := ConnAckBadUsernameOrPass
			if level == ProtocolMQTT50 {
				rc = ReasonBadUserNameOrPassword
			}
			_ = WritePacket(conn, &ConnAckPacket{ReasonCode: rc}, level)
			return
		}
	}

	sess := &clientSession{
		conn:              conn,
		reader:            br,
		writeTimeout:      s.cfg.WriteTimeout,
		protocolLevel:     level,
		clientID:          clientID,
		username:          connectPkt.Username,
		keepAlive:         connectPkt.KeepAlive,
		receiveMaximum:    ^uint16(0),
		connectedAt:       s.cfg.Now(),
		subscriptions:     make(map[string]SubscriptionOptions),
		vectored:          isTCP(conn),
		done:              make(chan struct{}),
		ready:             make(chan struct{}),
		qos2Inbound:       make(map[uint16]struct{}),
		inflightQoS1:      make(map[uint16]struct{}),
		inflightQoS2:      make(map[uint16]struct{}),
		inflightQoS2Rel:   make(map[uint16]struct{}),
		durableQoS2:       make(map[uint16]struct{}),
		qos2Sent:          make(map[uint16]struct{}),
		offlineDeliveries: make(map[uint16]offlineDelivery),
		offlineQoS0:       make(map[uint64]struct{}),
	}
	sess.offlineWritten = func() { s.scheduleOfflineWork(sess, offlineAckRequested) }
	if connectPkt.Properties.ReceiveMaximum != nil && *connectPkt.Properties.ReceiveMaximum != 0 {
		sess.receiveMaximum = *connectPkt.Properties.ReceiveMaximum
	}
	sess.outbox = s.newSessionOutbox(sess)
	if connectPkt.WillFlag {
		sess.will = &willMessage{
			Topic:      connectPkt.WillTopic,
			Payload:    append([]byte(nil), connectPkt.WillPayload...),
			QoS:        connectPkt.WillQoS,
			Retain:     connectPkt.WillRetain,
			Properties: connectPkt.WillProperties.Clone(),
		}
	}

	// Claim the replicated session before exposing this connection locally.
	// MQTT 3.1.1 persistent sessions never expire; MQTT 5.0 defaults to an
	// immediate expiry unless Session Expiry Interval says otherwise.
	var claim ClaimSessionResult
	if s.cfg.PersistentStore != nil {
		expiryNS := int64(0)
		if level == ProtocolMQTT311 && !connectPkt.CleanStart {
			expiryNS = clustermqtt.SessionNeverExpires
		} else if level == ProtocolMQTT50 && connectPkt.Properties.SessionExpiryInterval != nil {
			seconds := *connectPkt.Properties.SessionExpiryInterval
			if seconds == ^uint32(0) {
				expiryNS = clustermqtt.SessionNeverExpires
			} else {
				expiryNS = int64(seconds) * int64(time.Second)
			}
		}
		var will *clustermqtt.WillRecord
		if sess.will != nil {
			will = willToRecord(sess.will, sess.username)
		}
		ctx, cancel := s.storeContext()
		var err error
		for {
			claim, err = s.cfg.PersistentStore.ClaimSession(ctx, ClaimSessionRequest{
				ClientID: clientID, CleanSession: connectPkt.CleanStart,
				SessionExpiryNS: expiryNS, Will: will, NowUnixNS: s.cfg.Now().UnixNano(),
			})
			if err != nil || claim.RequiredWill == nil {
				break
			}
			s.closeClientForWill(clientID)
			if claim.WillReady {
				err = s.publishClaimedWill(*claim.RequiredWill)
				if err != nil {
					s.abortWillPublish(*claim.RequiredWill)
					s.dispatchRecoveredWill(*claim.RequiredWill)
					break
				}
			} else {
				select {
				case <-ctx.Done():
					err = ctx.Err()
				case <-time.After(10 * time.Millisecond):
				}
				if err != nil {
					break
				}
			}
		}
		cancel()
		if errors.Is(err, ErrSessionQueueSuperseded) {
			// Taken over during CONNECT: close with no CONNACK, as
			// sessionSuperseded does below and as RabbitMQ ends a displaced
			// connection.
			return
		}
		if err != nil {
			rc := ConnAckServerUnavailable
			if level == ProtocolMQTT50 {
				rc = ReasonServerUnavailable
			}
			_ = WritePacket(conn, &ConnAckPacket{ReasonCode: rc}, level)
			return
		}
		sess.epoch = claim.Epoch
		sess.claimEpoch = claim.ClaimEpoch
		sess.queueGeneration = claim.QueueGeneration
		sess.priorRelease = claim.SessionPresent && claim.PrevConnected
		sess.sessionExpiryNS = expiryNS
		for pid := range claim.QoS2InboundPIDs {
			sess.qos2Inbound[pid] = struct{}{}
		}
		for _, record := range claim.QoS2Outgoing {
			if current := sess.qos2Sequence.Load(); record.Sequence > current {
				sess.qos2Sequence.Store(record.Sequence)
			}
			sess.durableQoS2[record.PacketID] = struct{}{}
			if record.Stage == clustermqtt.QoS2OutgoingPubRel {
				sess.inflightQoS2Rel[record.PacketID] = struct{}{}
			} else {
				sess.inflightQoS2[record.PacketID] = struct{}{}
			}
		}
	}
	if claim.RequiredWill == nil {
		s.cancelPendingWills(clientID, claim.Epoch)
	}

	// Register session and handle ClientID session takeover cleanly WITHOUT firing old LWT.
	s.clientsMu.Lock()
	if s.closed.Load() {
		s.clientsMu.Unlock()
		return
	}
	if s.cfg.PersistentStore != nil && s.sessionSuperseded(sess) {
		s.clientsMu.Unlock()
		return
	}
	old := s.clients[clientID]
	s.clients[clientID] = sess
	s.clientsMu.Unlock()

	if old != nil {
		old.unsubscribeAll(s.trie)
		if old.suppressWill.CompareAndSwap(false, true) {
			old.disconnectTakenOver()
		}
	}
	for _, sub := range claim.Subscriptions {
		sess.subscribe(s.trie, sub.Filter, SubscriptionOptions{QoS: sub.QoS, NoLocal: sub.NoLocal, RetainAsPublished: sub.RetainAsPublished, RetainHandling: sub.RetainHandling, ID: sub.SubID})
	}

	sess.startWriter()

	graceful := false
	var disconnectOverride *int64
	defer func() {
		sess.unsubscribeAll(s.trie)
		sess.close()
		sess.writerWg.Wait()

		s.clientsMu.Lock()
		if s.clients[clientID] == sess {
			delete(s.clients, clientID)
		}
		s.clientsMu.Unlock()

		clearWill := graceful || sess.suppressWill.Load()
		if s.cfg.PersistentStore != nil && sess.epoch != 0 {
			s.releaseOfflineReservations(sess)
			req := DisconnectRequest{
				ClientID: clientID, Epoch: sess.epoch,
				ClearWill: clearWill, NowUnixNS: s.cfg.Now().UnixNano(),
			}
			if disconnectOverride != nil {
				req.HasSessionExpiryOverride = true
				req.SessionExpiryNS = *disconnectOverride
			}
			ctx, cancel := s.storeContext()
			fenced, _ := s.cfg.PersistentStore.Disconnect(ctx, req)
			cancel()
			if !fenced && !clearWill && sess.will != nil {
				expiryNS := sess.sessionExpiryNS
				if disconnectOverride != nil {
					expiryNS = *disconnectOverride
				}
				nowNS := req.NowUnixNS
				pending := RecoveredWill{
					ClientID: clientID, Epoch: sess.epoch,
					Will:            willToRecord(sess.will, sess.username),
					PublishAtUnixNS: willDeadlineNS(nowNS, expiryNS, sess.will),
				}
				s.dispatchRecoveredWill(pending)
			}
		} else if !clearWill && sess.will != nil {
			_ = s.publishWill(sess)
		}
	}()

	// Send CONNACK.
	connAck := &ConnAckPacket{
		SessionPresent: claim.SessionPresent,
		ReasonCode:     ConnAckAccepted,
	}
	if level == ProtocolMQTT50 {
		avail := byte(1)
		maxPkt := uint32(s.cfg.MaxPacketSize)
		connAck.Properties = Properties{
			AssignedClientID:     assignedClientID,
			MaximumPacketSize:    &maxPkt,
			RetainAvailable:      &avail,
			WildcardSubAvailable: &avail,
			SharedSubAvailable:   &avail,
		}
	}
	if err := sess.writePacket(connAck); err != nil {
		return
	}
	if claim.SessionPresent && !s.resumeQoS2Outgoing(sess, claim.QoS2Outgoing) {
		return
	}
	// A persistent session consumes its queue for as long as it is connected,
	// as a RabbitMQ MQTT connection consumes its session queue: other nodes
	// enqueue to it directly (cluster-arch.md 4.3).
	if s.cfg.PersistentStore != nil && (claim.SessionPresent || sess.sessionExpiryNS != 0) && !s.refillOffline(sess) {
		return
	}
	sess.markReady()
	s.watchPeerRequeues(sess, &claim)

	// Main packet read loop.
	for {
		if !s.parkPublisher(sess) {
			return
		}
		if sess.keepAlive > 0 {
			timeout := time.Duration(float64(sess.keepAlive) * s.cfg.KeepAliveGrace * float64(time.Second))
			_ = conn.SetReadDeadline(time.Now().Add(timeout))
		} else {
			_ = conn.SetReadDeadline(time.Time{})
		}

		pkt, readAt, err := s.readIngressPacket(sess)
		if err != nil {
			return
		}
		if s.cfg.PersistentStore != nil && s.fenceSuperseded(sess) {
			return
		}

		switch p := pkt.(type) {
		case *PingReqPacket:
			if err := sess.writePacket(&PingRespPacket{}); err != nil {
				return
			}
		case *DisconnectPacket:
			if level == ProtocolMQTT50 && p.Properties.SessionExpiryInterval != nil {
				seconds := *p.Properties.SessionExpiryInterval
				v := int64(seconds) * int64(time.Second)
				if seconds == ^uint32(0) {
					v = clustermqtt.SessionNeverExpires
				}
				disconnectOverride = &v
			}
			if level == ProtocolMQTT50 && p.ReasonCode == ReasonDisconnectWithWill {
				graceful = false
			} else {
				graceful = true
			}
			return
		case *PublishPacket:
			if !s.handlePublishPacket(sess, p, readAt) {
				return
			}
		case *PubAckPacket:
			if !s.handlePubAckPacket(sess, p) {
				return
			}
		case *PubRecPacket:
			sess.inflightMu.Lock()
			_, durable := sess.durableQoS2[p.PacketID]
			sess.inflightMu.Unlock()
			if level == ProtocolMQTT50 && p.ReasonCode >= 0x80 {
				if durable {
					ctx, cancel := s.storeContext()
					fenced, err := s.cfg.PersistentStore.ReleaseQoS2Outgoing(ctx, sess.clientID, sess.epoch, p.PacketID, s.cfg.Now().UnixNano())
					cancel()
					if err != nil || fenced {
						return
					}
				}
				if !s.settleOffline(sess, p.PacketID) {
					return
				}
				sess.deliveryMu.Lock()
				sess.inflightMu.Lock()
				delete(sess.inflightQoS2, p.PacketID)
				delete(sess.durableQoS2, p.PacketID)
				delete(sess.qos2Sent, p.PacketID)
				sess.inflightMu.Unlock()
				refilled, offlineDrained := s.refillQoS2Window(sess, false)
				refillOffline := offlineDrained || sess.offlineMore
				sess.deliveryMu.Unlock()
				if !refilled {
					return
				}
				if refillOffline && !s.refillOffline(sess) {
					return
				}
				continue
			}
			if durable {
				ctx, cancel := s.storeContext()
				fenced, err := s.cfg.PersistentStore.AdvanceQoS2Outgoing(
					ctx, sess.clientID, sess.epoch, p.PacketID,
					clustermqtt.QoS2OutgoingPubRel, s.cfg.Now().UnixNano(),
				)
				cancel()
				if err != nil || fenced {
					return
				}
			}
			sess.inflightMu.Lock()
			delete(sess.inflightQoS2, p.PacketID)
			sess.inflightQoS2Rel[p.PacketID] = struct{}{}
			sess.inflightMu.Unlock()
			if err := sess.writePacket(&PubRelPacket{PacketID: p.PacketID}); err != nil {
				return
			}
		case *PubRelPacket:
			_, found := sess.qos2Inbound[p.PacketID]
			if found && s.cfg.PersistentStore != nil {
				ctx, cancel := s.storeContext()
				fenced, err := s.cfg.PersistentStore.ReleaseQoS2Inbound(ctx, sess.clientID, sess.epoch, p.PacketID, s.cfg.Now().UnixNano())
				cancel()
				if err != nil || fenced {
					return
				}
			}
			delete(sess.qos2Inbound, p.PacketID)
			rc := ReasonSuccess
			if !found && level == ProtocolMQTT50 {
				rc = ReasonPacketIDNotFound
			}
			if err := sess.writePacket(&PubCompPacket{PacketID: p.PacketID, ReasonCode: rc}); err != nil {
				return
			}
		case *PubCompPacket:
			sess.inflightMu.Lock()
			_, durable := sess.durableQoS2[p.PacketID]
			sess.inflightMu.Unlock()
			if durable {
				ctx, cancel := s.storeContext()
				fenced, err := s.cfg.PersistentStore.ReleaseQoS2Outgoing(ctx, sess.clientID, sess.epoch, p.PacketID, s.cfg.Now().UnixNano())
				cancel()
				if err != nil || fenced {
					return
				}
			}
			if !s.settleOffline(sess, p.PacketID) {
				return
			}
			sess.deliveryMu.Lock()
			sess.inflightMu.Lock()
			delete(sess.inflightQoS2Rel, p.PacketID)
			delete(sess.durableQoS2, p.PacketID)
			delete(sess.qos2Sent, p.PacketID)
			sess.inflightMu.Unlock()
			refilled, offlineDrained := s.refillQoS2Window(sess, false)
			refillOffline := offlineDrained || sess.offlineMore
			sess.deliveryMu.Unlock()
			if !refilled {
				return
			}
			if refillOffline && !s.refillOffline(sess) {
				return
			}
		case *SubscribePacket:
			if !s.handleSubscribe(sess, p) {
				return
			}
		case *UnsubscribePacket:
			if !s.handleUnsubscribe(sess, p) {
				return
			}
		default:
			// Protocol error (e.g., second CONNECT).
			return
		}
	}
}

// A replacement can finish its initial drain before the old connection releases
// its reservations. Wake it after requeue so those messages need no later publish
// to become visible. Clean-start sessions use a different queue generation.
func (s *Server) refillReplacementSession(previous *clientSession) {
	s.clientsMu.RLock()
	replacement := s.clients[previous.clientID]
	s.clientsMu.RUnlock()
	if replacement == nil || replacement == previous || replacement.queueGeneration != previous.queueGeneration {
		return
	}
	go func() {
		// Initial replay owns the outgoing state until the CONNACK/replay
		// sequence completes; cleanup must not start a competing claim early.
		if replacement.awaitReady() == nil {
			s.scheduleOfflineRefill(replacement)
		}
	}()
}

func (s *Server) handlePublish(sess *clientSession, p *PublishPacket) bool {
	sess.published.Add(1)
	if !IsValidTopicName(p.Topic) {
		return false
	}

	if s.cfg.Authenticator != nil {
		if !s.cfg.Authenticator.AuthorizeMQTT(sess.username, sess.clientID, "publish", p.Topic, p.QoS, p.Retain) {
			if sess.protocolLevel == ProtocolMQTT50 {
				switch p.QoS {
				case 1:
					_ = sess.writePacket(&PubAckPacket{PacketID: p.PacketID, ReasonCode: ReasonNotAuthorized})
				case 2:
					_ = sess.writePacket(&PubRecPacket{PacketID: p.PacketID, ReasonCode: ReasonNotAuthorized})
				}
				return true
			}
			// MQTT 3.1.1 has no PUBACK/PUBREC error code; disconnect on unauthorized QoS 1/2
			// and drop unauthorized QoS 0 without routing or retaining.
			return p.QoS == 0
		}
	}

	switch p.QoS {
	case 0:
		// QoS 0 fast path: zero disk I/O, immediate in-memory route.
		if !s.applyRetain(p.Topic, p.Payload, p.QoS, p.Retain, &p.Properties) {
			return false
		}
		_, err := s.publishOrigin(p.Topic, p.Payload, p.QoS, p.Retain, p.Properties, true, sess.clientID)
		return err == nil

	case 1:
		if !s.applyRetain(p.Topic, p.Payload, p.QoS, p.Retain, &p.Properties) {
			return false
		}
		if _, err := s.publishOrigin(p.Topic, p.Payload, p.QoS, p.Retain, p.Properties, true, sess.clientID); err != nil {
			if sess.protocolLevel == ProtocolMQTT50 {
				return sess.writePacket(&PubAckPacket{PacketID: p.PacketID, ReasonCode: ReasonUnspecifiedError}) == nil
			}
			if !qos1Acked(err) {
				return false
			}
		}
		return sess.writePacket(&PubAckPacket{PacketID: p.PacketID, ReasonCode: ReasonSuccess}) == nil

	case 2:
		// QoS 2 exactly-once deduplication: only deliver on first receipt of PacketID.
		_, dup := sess.qos2Inbound[p.PacketID]
		if s.cfg.PersistentStore != nil {
			ctx, cancel := s.storeContext()
			var fenced bool
			var err error
			dup, fenced, err = s.cfg.PersistentStore.RecordQoS2Inbound(ctx, sess.clientID, sess.epoch, p.PacketID, s.cfg.Now().UnixNano())
			cancel()
			if err != nil || fenced {
				return false
			}
		}
		if !dup {
			sess.qos2Inbound[p.PacketID] = struct{}{}
			if !s.applyRetain(p.Topic, p.Payload, p.QoS, p.Retain, &p.Properties) {
				s.releaseFailedQoS2(sess, p.PacketID)
				return false
			}
			if _, err := s.publishOrigin(p.Topic, p.Payload, p.QoS, p.Retain, p.Properties, true, sess.clientID); err != nil {
				s.releaseFailedQoS2(sess, p.PacketID)
				if sess.protocolLevel == ProtocolMQTT50 {
					return sess.writePacket(&PubRecPacket{PacketID: p.PacketID, ReasonCode: ReasonUnspecifiedError}) == nil
				}
				return false
			}
		}
		return sess.writePacket(&PubRecPacket{PacketID: p.PacketID, ReasonCode: ReasonSuccess}) == nil

	default:
		return false
	}
}

func (s *Server) releaseFailedQoS2(sess *clientSession, packetID uint16) {
	delete(sess.qos2Inbound, packetID)
	if s.cfg.PersistentStore == nil {
		return
	}
	ctx, cancel := s.storeContext()
	_, _ = s.cfg.PersistentStore.ReleaseQoS2Inbound(ctx, sess.clientID, sess.epoch, packetID, s.cfg.Now().UnixNano())
	cancel()
}

func (s *Server) handleSubscribe(sess *clientSession, p *SubscribePacket) bool {
	// MQTT 5 §3.8.3.1 makes No Local on a shared subscription a
	// protocol error. Validate the entire packet before changing state.
	for _, sub := range p.Subscriptions {
		if sub.NoLocal && strings.HasPrefix(sub.TopicFilter, "$share/") {
			_ = sess.writeFinal(&DisconnectPacket{ReasonCode: ReasonProtocolError})
			return false
		}
	}
	reasonCodes := make([]byte, len(p.Subscriptions))
	type replayItem struct {
		msg RetainedMessage
		qos byte
	}
	var replays []replayItem
	nowNS := s.cfg.Now().UnixNano()

	for i, sub := range p.Subscriptions {
		_, filter, isShared, valid := ParseSharedSubscription(sub.TopicFilter)
		if !valid || sub.QoS > 2 {
			if sess.protocolLevel == ProtocolMQTT50 {
				reasonCodes[i] = ReasonTopicFilterInvalid
			} else {
				reasonCodes[i] = SubAckFailure
			}
			continue
		}

		if s.cfg.Authenticator != nil {
			if !s.cfg.Authenticator.AuthorizeMQTT(sess.username, sess.clientID, "subscribe", filter, sub.QoS, false) {
				if sess.protocolLevel == ProtocolMQTT50 {
					reasonCodes[i] = ReasonNotAuthorized
				} else {
					reasonCodes[i] = SubAckFailure
				}
				continue
			}
		}

		grantedQoS := sub.QoS
		var subID uint32
		if len(p.Properties.SubscriptionIdentifiers) == 1 {
			subID = p.Properties.SubscriptionIdentifiers[0]
		}
		if s.cfg.PersistentStore != nil {
			ctx, cancel := s.storeContext()
			fenced, err := s.cfg.PersistentStore.SaveSubscription(ctx, sess.clientID, sess.epoch, clustermqtt.SubscriptionRecord{
				Filter: sub.TopicFilter, QoS: grantedQoS, NoLocal: sub.NoLocal,
				RetainAsPublished: sub.RetainAsPublished, RetainHandling: sub.RetainHandling, SubID: subID,
			}, nowNS)
			cancel()
			if err != nil || fenced {
				return false
			}
		}
		ok, unchanged := sess.subscribe(s.trie, sub.TopicFilter, SubscriptionOptions{
			QoS: grantedQoS, NoLocal: sub.NoLocal, RetainAsPublished: sub.RetainAsPublished, RetainHandling: sub.RetainHandling, ID: subID,
		})
		if !ok {
			return false
		}
		reasonCodes[i] = grantedQoS

		// MQTT 5.0 §4.8.2: retained messages are NOT sent for shared
		// subscriptions. Retain Handling as RabbitMQ 4.4 applies it
		// (rabbit_mqtt_processor.erl SUBSCRIBE :500-517): a filter whose
		// options are all unchanged gets them only with 0; a new filter or
		// changed options get them unless 2.
		// The replay looks the filter up as a topic, so a wildcard filter
		// gets none: "Wildcards are currently not supported when fetching
		// retained messages" (send_retained_message/3).
		sendRetained := sub.RetainHandling == 0 || sub.RetainHandling == 1 && !unchanged
		if !isShared && sendRetained {
			var msg RetainedMessage
			var found bool
			if s.cfg.PersistentStore != nil {
				msg, found = s.cfg.PersistentStore.GetRetained(filter, nowNS)
			} else {
				msg, found = s.retained.Get(filter, nowNS)
			}
			qos := min(msg.QoS, grantedQoS)
			if found && (s.cfg.Authenticator == nil ||
				s.cfg.Authenticator.AuthorizeMQTT(sess.username, sess.clientID, "subscribe", msg.Topic, qos, false)) {
				replays = append(replays, replayItem{msg: msg, qos: qos})
			}
		}
	}

	if err := sess.writePacket(&SubAckPacket{PacketID: p.PacketID, ReasonCodes: reasonCodes}); err != nil {
		return false
	}

	for _, item := range replays {
		props := item.msg.Properties.Clone()
		if item.msg.ExpiresAtUnixNS > 0 {
			remSec := (item.msg.ExpiresAtUnixNS - nowNS) / int64(time.Second)
			if remSec < 1 {
				remSec = 1
			}
			v := uint32(remSec)
			props.MessageExpiryInterval = &v
		}
		sess.deliveryMu.Lock()
		_, err := s.deliverWindowedToSession(
			sess, item.msg.Topic, item.msg.Payload, item.qos, routed{retain: true},
			&props, item.msg.ExpiresAtUnixNS, offlineDelivery{},
		)
		sess.deliveryMu.Unlock()
		if err != nil {
			return false
		}
	}
	return true
}

func (s *Server) handleUnsubscribe(sess *clientSession, p *UnsubscribePacket) bool {
	var reasonCodes []byte
	if sess.protocolLevel == ProtocolMQTT50 {
		reasonCodes = make([]byte, len(p.TopicFilters))
	}
	for i, f := range p.TopicFilters {
		if s.cfg.PersistentStore != nil {
			ctx, cancel := s.storeContext()
			fenced, err := s.cfg.PersistentStore.RemoveSubscription(ctx, sess.clientID, sess.epoch, f, s.cfg.Now().UnixNano())
			cancel()
			if err != nil || fenced {
				return false
			}
		}
		existed, ok := sess.unsubscribe(s.trie, f)
		if !ok {
			return false
		}
		if sess.protocolLevel == ProtocolMQTT50 {
			if existed {
				reasonCodes[i] = ReasonSuccess
			} else {
				reasonCodes[i] = ReasonNoSubscriptionExisted
			}
		}
	}
	return sess.writePacket(&UnsubAckPacket{PacketID: p.PacketID, ReasonCodes: reasonCodes}) == nil
}

func (s *Server) applyRetain(topic string, payload []byte, qos byte, retain bool, props *Properties) bool {
	if !retain {
		return true
	}
	nowNS := s.cfg.Now().UnixNano()
	var expiresAt int64
	if props.MessageExpiryInterval != nil {
		if seconds := *props.MessageExpiryInterval; seconds == 0 {
			// An immediately expired publication replaces any prior retained
			// value without leaving an expired record in retained storage.
			payload = nil
		} else {
			expiresAt = nowNS + int64(seconds)*int64(time.Second)
		}
	}
	msg := RetainedMessage{
		Topic:           topic,
		Payload:         payload,
		QoS:             qos,
		Properties:      *props,
		TimestampUnixNS: nowNS,
		ExpiresAtUnixNS: expiresAt,
	}
	if s.cfg.PersistentStore != nil {
		ctx, cancel := s.storeContext()
		err := s.cfg.PersistentStore.SetRetained(ctx, msg)
		cancel()
		return err == nil
	}
	s.retained.Set(topic, msg)
	return true
}

func (s *Server) publishWill(sess *clientSession) error {
	return s.publishWillMessage(sess.username, sess.clientID, sess.will)
}

func (s *Server) publishWillMessage(username, clientID string, w *willMessage) error {
	if w == nil {
		return nil
	}
	if s.cfg.Authenticator != nil {
		if !s.cfg.Authenticator.AuthorizeMQTT(username, clientID, "publish", w.Topic, w.QoS, w.Retain) {
			// A current ACL denial is a handled Will, not a transient routing
			// failure. Acknowledging it prevents endless replay after revocation.
			return nil
		}
	}
	// Will Delay Interval is a CONNECT Will property, not a PUBLISH property.
	// Recovery publishes immediately by policy, and the stored metadata remains
	// untouched for audit/retry purposes.
	publishProps := w.Properties.Clone()
	publishProps.WillDelayInterval = nil
	if !s.applyRetain(w.Topic, w.Payload, w.QoS, w.Retain, &publishProps) {
		return errors.New("mqtt: failed to persist Will retain state")
	}
	_, err := s.publishOrigin(w.Topic, w.Payload, w.QoS, w.Retain, publishProps, true, clientID)
	return err
}

func willDeadlineNS(disconnectedAtNS, sessionExpiryNS int64, will *willMessage) int64 {
	delaySec := uint32(0)
	if will != nil && will.Properties.WillDelayInterval != nil {
		delaySec = *will.Properties.WillDelayInterval
	}
	delayNS := int64(delaySec) * int64(time.Second)
	deadline := disconnectedAtNS
	if disconnectedAtNS <= math.MaxInt64-delayNS {
		deadline += delayNS
	} else {
		deadline = math.MaxInt64
	}
	if sessionExpiryNS >= 0 {
		expiryDeadline := disconnectedAtNS
		if disconnectedAtNS <= math.MaxInt64-sessionExpiryNS {
			expiryDeadline += sessionExpiryNS
		} else {
			expiryDeadline = math.MaxInt64
		}
		if expiryDeadline < deadline {
			deadline = expiryDeadline
		}
	}
	return deadline
}

func (s *Server) closeClientForWill(clientID string) {
	s.clientsMu.RLock()
	old := s.clients[clientID]
	s.clientsMu.RUnlock()
	if old != nil {
		old.close()
	}
}

func (s *Server) publishClaimedWill(pending RecoveredWill) error {
	if pending.Will == nil {
		return nil
	}
	stopRenew := make(chan struct{})
	if pending.AttemptID != 0 {
		go func() {
			ticker := time.NewTicker(10 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-stopRenew:
					return
				case <-ticker.C:
					renewCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					_, _, _, _ = s.cfg.PersistentStore.BeginWillPublish(renewCtx, pending, s.cfg.Now().UnixNano())
					cancel()
				}
			}
		}()
	}
	defer close(stopRenew)
	if err := s.publishWillMessage(pending.Will.Username, pending.ClientID, willFromRecord(pending.Will)); err != nil {
		return err
	}
	completeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, err := s.cfg.PersistentStore.CompleteWillPublish(completeCtx, pending, s.cfg.Now().UnixNano())
	cancel()
	return err
}

func (s *Server) abortWillPublish(pending RecoveredWill) {
	cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, _ = s.cfg.PersistentStore.AbortWillPublish(cleanupCtx, pending, s.cfg.Now().UnixNano())
	cancel()
}

func (s *Server) dispatchRecoveredWill(pending RecoveredWill) {
	now := s.cfg.Now().UnixNano()
	if pending.PublishAtUnixNS <= now {
		ctx, cancel := s.storeContext()
		err := s.publishRecoveredWill(ctx, pending)
		cancel()
		if err == nil {
			return
		}
	}
	delay := time.Duration(0)
	if pending.PublishAtUnixNS > now {
		delay = time.Duration(pending.PublishAtUnixNS - now)
	}
	cancelCh := make(chan struct{})
	s.willMu.Lock()
	old := s.willTimers[pending.ClientID]
	if old.epoch > pending.Epoch || s.cfg.PersistentStore.LocalSessionEpoch(pending.ClientID) > pending.Epoch {
		s.willMu.Unlock()
		return
	}
	if old.cancel != nil {
		close(old.cancel)
	}
	s.willTimers[pending.ClientID] = scheduledWill{epoch: pending.Epoch, cancel: cancelCh}
	s.willMu.Unlock()
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer func() {
			s.willMu.Lock()
			if s.willTimers[pending.ClientID].cancel == cancelCh {
				delete(s.willTimers, pending.ClientID)
			}
			s.willMu.Unlock()
		}()
		for {
			timer := time.NewTimer(delay)
			select {
			case <-s.stopCh:
				timer.Stop()
				return
			case <-cancelCh:
				timer.Stop()
				return
			case <-timer.C:
			}
			ctx, cancel := s.storeContext()
			err := s.publishRecoveredWill(ctx, pending)
			cancel()
			if err == nil {
				return
			}
			delay = 100 * time.Millisecond
		}
	}()
}

func (s *Server) cancelPendingWills(clientID string, beforeEpoch uint64) {
	s.willMu.Lock()
	defer s.willMu.Unlock()
	if old := s.willTimers[clientID]; old.cancel != nil && old.epoch < beforeEpoch {
		close(old.cancel)
		delete(s.willTimers, clientID)
	}
}

func (s *Server) publishRecoveredWill(ctx context.Context, pending RecoveredWill) error {
	attemptID, ready, fenced, err := s.cfg.PersistentStore.BeginWillPublish(ctx, pending, s.cfg.Now().UnixNano())
	if err != nil || fenced || !ready {
		return err
	}
	pending.AttemptID = attemptID
	if err := s.publishClaimedWill(pending); err != nil {
		s.abortWillPublish(pending)
		return err
	}
	return nil
}

// PublishRecoveredWills handles Wills retained by crash recovery and
// acknowledges each one only after authorization and routing succeed. If the
// process dies between routing and acknowledgment, the next startup retries;
// subscribers must therefore tolerate a duplicate in that narrow window.
func (s *Server) PublishRecoveredWills(ctx context.Context, recovered []RecoveredWill) error {
	if s.cfg.PersistentStore == nil {
		return nil
	}
	for _, pending := range recovered {
		if pending.Will == nil {
			continue
		}
		if pending.PublishAtUnixNS > s.cfg.Now().UnixNano() {
			s.dispatchRecoveredWill(pending)
			continue
		}
		if err := s.publishRecoveredWill(ctx, pending); err != nil {
			if errors.Is(err, ErrWillPublishBusy) {
				s.dispatchRecoveredWill(pending)
				continue
			}
			return err
		}
	}
	return nil
}

// RecoverStoredWills claims this node's crash-surviving sessions and publishes
// their Wills. Startup calls this after installing optional publish hooks but
// before accepting clients.
func (s *Server) RecoverStoredWills(ctx context.Context) error {
	if s.cfg.PersistentStore == nil {
		return nil
	}
	// A flag left by this node's previous run names subscribers that are gone.
	if err := s.syncEphemeralFlag(true); err != nil {
		return err
	}
	afterClientID := ""
	for {
		batch, err := s.cfg.PersistentStore.RecoverOwnedSessionsAfter(ctx, s.cfg.Now().UnixNano(), afterClientID)
		if err != nil {
			return err
		}
		if err := s.PublishRecoveredWills(ctx, batch.Wills); err != nil {
			return err
		}
		if !batch.More {
			return nil
		}
		if batch.NextAfter == "" || batch.NextAfter <= afterClientID {
			return errors.New("mqtt: Will recovery cursor did not advance")
		}
		afterClientID = batch.NextAfter
	}
}

// SharedTarget identifies the one connected member selected for a matching
// shared-subscription group. Filter is the complete $share/... filter so the
// receiving broker can reject a stale selection after an unsubscribe.
type SharedTarget struct {
	ClientID string
	Filter   string
	QoS      byte
}

type sharedSubscriptionMatcher interface {
	MatchShared(topic string) []SharedTarget
}

// routed is how a routed message reached one session: the RETAIN flag it was
// published with and the session's filters that matched (stamp). A message
// that was not routed has no filters.
type routed struct {
	retain  bool
	filters []string
}

// origin is what delivery needs of a message's publisher beyond the topic:
// the publishing MQTT client (No Local) and its RETAIN flag (Retain As
// Published). An AMQP or internal publish has no client.
//
//nolint:gocritic // Routing owns a property snapshot across local and peer delivery.
type origin struct {
	publisher string
	retain    bool
}

func (s *Server) route(topic string, payload []byte, pubQoS byte, props Properties) (int, error) {
	return s.routeWithPublishBatch(topic, payload, pubQoS, &props, origin{}, nil)
}

func (s *Server) routeWithPublishBatch(
	topic string,
	payload []byte,
	pubQoS byte,
	props *Properties,
	from origin,
	batch *mqttPublishBatch,
) (int, error) {
	var sharedTargets []SharedTarget
	includeLocalShared := true
	if matcher, ok := s.cfg.PersistentStore.(sharedSubscriptionMatcher); ok && s.cfg.ForwardLive != nil {
		// Select once from replicated session state and carry that decision to
		// every peer. Letting each broker pick locally would duplicate a group.
		sharedTargets = matcher.MatchShared(topic)
		includeLocalShared = false
	}
	delivered, localErr := s.routeLocalWithPublishBatch(topic, payload, pubQoS, props, from, includeLocalShared, sharedTargets, false, batch)
	if s.cfg.PersistentStore == nil {
		return delivered, localErr
	}
	nowNS := s.cfg.Now().UnixNano()
	remote := s.cfg.PersistentStore.MatchRemote(topic, pubQoS, nowNS, sharedTargets, from.publisher)
	if len(remote.Nodes) > 0 && s.cfg.ForwardLive != nil {
		delivered += s.cfg.ForwardLive(remote.Nodes, topic, payload, pubQoS, from.retain, *props, sharedTargets)
	}
	if len(remote.Durable) > 0 {
		var expiresAt int64
		if props.MessageExpiryInterval != nil && *props.MessageExpiryInterval > 0 {
			expiresAt = nowNS + int64(*props.MessageExpiryInterval)*int64(time.Second)
		}
		for _, target := range remote.Durable {
			qos := target.QoS
			err := s.enqueueDurablePublish(target.ClientID, target.QueueGeneration, &OfflineMessage{
				Topic: topic, Payload: payload, QoS: qos, Retain: from.retain, Filters: target.Filters,
				Properties: *props, ExpiresAtUnixNS: expiresAt,
			}, nil, batch)
			if err != nil {
				return delivered, err
			}
			delivered++
		}
	}

	return delivered, localErr
}

//nolint:gocyclo // Recipient selection and ready-order delivery share mutable delivery counts and first-error state.
func (s *Server) routeLocalWithPublishBatch(
	topic string,
	payload []byte,
	pubQoS byte,
	props *Properties,
	from origin,
	includeShared bool,
	sharedTargets []SharedTarget,
	fromPeer bool,
	batch *mqttPublishBatch,
) (int, error) {
	delivered := s.routeEphemeral(topic, payload, pubQoS)
	var durableErr error
	matches := s.trie.match(topic, includeShared)
	for _, target := range sharedTargets {
		_, concrete, shared, valid := ParseSharedSubscription(target.Filter)
		if valid && shared && matchTopicFilter(concrete, topic) {
			matches = append(matches, MatchedSubscription{
				ClientID: target.ClientID, QoS: target.QoS, SharedFilter: target.Filter, Filters: oneFilter(target.Filter),
			})
		}
	}
	if len(matches) > 0 {
		type recipient struct {
			sess         *clientSession
			qos          byte
			sharedFilter string
			filters      []string
		}
		targets := make([]recipient, 0, len(matches))
		s.clientsMu.RLock()
		for _, match := range matches {
			if match.NoLocal && match.ClientID == from.publisher {
				// MQTT 5 No Local on every matching filter of the publisher.
				continue
			}
			c := s.clients[match.ClientID]
			if c == nil {
				continue
			}
			qos := min(pubQoS, match.QoS)
			if match.SharedFilter != "" {
				c.subMu.Lock()
				granted, subscribed := c.subscriptions[match.SharedFilter]
				c.subMu.Unlock()
				if !subscribed {
					continue
				}
				qos = min(qos, granted.QoS)
			}
			if fromPeer && s.cfg.PersistentStore != nil && persistentQueued(c.sessionExpiryNS, qos, match.SharedFilter) {
				// The origin enqueued this one to the session's queue.
				continue
			}
			targets = append(targets, recipient{sess: c, qos: qos, sharedFilter: match.SharedFilter, filters: match.Filters})
		}
		s.clientsMu.RUnlock()

		deliver := func(t recipient) {
			if s.cfg.PersistentStore != nil && s.fenceSuperseded(t.sess) {
				return
			}
			if s.cfg.Authenticator != nil && !s.cfg.Authenticator.AuthorizeMQTT(t.sess.username, t.sess.clientID, "subscribe", topic, t.qos, false) {
				return
			}
			if _, err := s.deliverMatchedToSessionWithBatch(t.sess, topic, payload, t.qos, routed{retain: from.retain, filters: t.filters}, props, t.sharedFilter, batch); err == nil {
				delivered++
			} else if durableErr == nil && t.qos == 1 && t.sharedFilter == "" && s.cfg.PersistentStore != nil && t.sess.sessionExpiryNS != 0 {
				durableErr = err
			}
		}
		// Do not hold other recipients behind a subscriber replaying its
		// previous session. Still wait for that subscriber before acknowledging
		// the publisher, so reliable deliveries retain their existing behavior.
		waiting := targets[:0]
		for _, t := range targets {
			select {
			case <-t.sess.ready:
				deliver(t)
			default:
				waiting = append(waiting, t)
			}
		}
		for _, t := range waiting {
			deliver(t)
		}
	}
	return delivered, durableErr
}

// LiveDropped returns how many QoS 0 messages live (SSE) subscribers have
// dropped because their socket was busy with more than RabbitMQ's
// mailbox_soft_limit queued.
func (s *Server) LiveDropped() uint64 { return s.liveDropped.Load() }

func (s *Server) routeEphemeral(topic string, payload []byte, pubQoS byte) int {
	delivered := 0
	s.ephMu.RLock()
	var msg *LiveMessage
	for _, sub := range s.ephSubs {
		if !matchTopicFilter(sub.filter, topic) {
			continue
		}
		if msg == nil {
			msg = &LiveMessage{
				Topic:           topic,
				Payload:         append([]byte(nil), payload...),
				QoS:             pubQoS,
				TimestampUnixNS: s.cfg.Now().UnixNano(),
			}
		}
		if sub.offer(msg) {
			delivered++
		}
	}
	s.ephMu.RUnlock()
	return delivered
}

// matchTopicFilter reports whether concrete MQTT topic matches filter according
// to MQTT §4.7 (including '+', '#', empty levels, and '$'-prefix isolation).
func matchTopicFilter(filter, topic string) bool {
	if filter == "" || topic == "" {
		return false
	}
	// MQTT §4.7.2: filters starting with '+' or '#' never match topics starting with '$'.
	if topic[0] == '$' && (filter[0] == '+' || filter[0] == '#') {
		return false
	}
	for {
		fl, remainingFilter, moreFilter := strings.Cut(filter, "/")
		if fl == "#" {
			return true
		}
		tl, remainingTopic, moreTopic := strings.Cut(topic, "/")
		if fl != "+" && fl != tl {
			return false
		}
		if !moreTopic {
			return !moreFilter || remainingFilter == "#"
		}
		if !moreFilter {
			return false
		}
		filter, topic = remainingFilter, remainingTopic
	}
}

func (s *Server) deliverToSession(
	sess *clientSession,
	topic string,
	payload []byte,
	qos byte,
	rt routed,
	props *Properties,
) (uint16, error) {
	pkt := &PublishPacket{
		QoS:        qos,
		Retain:     rt.retain,
		Topic:      topic,
		Properties: *props,
		Payload:    payload,
	}
	sess.stamp(pkt, rt.filters)
	switch qos {
	case 1:
		pkt.PacketID = sess.reservePacketID(1)
	case 2:
		pkt.PacketID = sess.reservePacketID(2)
	}
	if qos > 0 && pkt.PacketID == 0 {
		return 0, errors.New("mqtt: no packet ID available")
	}
	if err := sess.enqueuePublish(pkt); err != nil {
		if qos == 1 {
			sess.inflightMu.Lock()
			delete(sess.inflightQoS1, pkt.PacketID)
			sess.inflightMu.Unlock()
		} else if qos == 2 {
			sess.inflightMu.Lock()
			delete(sess.inflightQoS2, pkt.PacketID)
			sess.inflightMu.Unlock()
		}
		return 0, err
	}
	return pkt.PacketID, nil
}

// deliverMatchedToSession preserves a shared QoS 2 assignment before the
// PUBLISH can reach the socket. Once committed, a local enqueue failure closes
// the target session but still counts as accepted: reconnect replay, not source
// retry or shared-member reselection, is the recovery path.
//
//nolint:gocyclo // Durable admission and packet-ID rollback form one ordered delivery transaction.
func (s *Server) deliverMatchedToSessionWithBatch(
	sess *clientSession,
	topic string,
	payload []byte,
	qos byte,
	rt routed,
	props *Properties,
	sharedFilter string,
	batch *mqttPublishBatch,
) (uint16, error) {
	if err := sess.awaitReady(); err != nil {
		return 0, err
	}
	select {
	case <-sess.done:
		return 0, errors.New("mqtt: session closed")
	default:
	}
	// A regular live QoS 1 delivery for a persistent session uses the same
	// durable queue and MQTT-settlement path as an offline delivery. Persisting
	// before exposing PUBLISH makes an unacknowledged copy survive process loss.
	// Shared delivery keeps its origin-selected direct path.
	if sharedFilter == "" && qos == 1 && s.cfg.PersistentStore != nil && sess.sessionExpiryNS != 0 {
		var expiresAt int64
		if props.MessageExpiryInterval != nil {
			expiresAt = s.cfg.Now().UnixNano() + int64(*props.MessageExpiryInterval)*int64(time.Second)
		}
		err := s.enqueueDurablePublish(sess.clientID, sess.queueGeneration, &OfflineMessage{
			Topic: topic, Payload: payload, QoS: qos, Retain: rt.retain, Filters: rt.filters,
			Properties: *props, ExpiresAtUnixNS: expiresAt,
		}, sess, batch)
		if err != nil {
			return 0, fmt.Errorf("mqtt: persist live QoS 1 delivery: %w", err)
		}
		return 0, nil
	}
	sess.deliveryMu.Lock()
	defer sess.deliveryMu.Unlock()
	select {
	case <-sess.done:
		return 0, errors.New("mqtt: session closed")
	default:
	}
	if sharedFilter == "" || qos != 2 || s.cfg.PersistentStore == nil || sess.sessionExpiryNS == 0 {
		var expiresAt int64
		if props.MessageExpiryInterval != nil {
			expiresAt = s.cfg.Now().UnixNano() + int64(*props.MessageExpiryInterval)*int64(time.Second)
		}
		return s.deliverWindowedToSession(sess, topic, payload, qos, rt, props, expiresAt, offlineDelivery{})
	}
	packetID := sess.reservePacketID(2)
	if packetID == 0 {
		return 0, errors.New("mqtt: no packet ID available")
	}
	nowNS := s.cfg.Now().UnixNano()
	var expiresAt int64
	if props.MessageExpiryInterval != nil {
		expiresAt = nowNS + int64(*props.MessageExpiryInterval)*int64(time.Second)
	}
	// The persisted record is the PUBLISH as delivered: stamp it now.
	outgoing := &PublishPacket{
		QoS: 2, Retain: rt.retain, Topic: topic, PacketID: packetID,
		Properties: *props, Payload: payload,
	}
	sess.stamp(outgoing, rt.filters)
	persisted, err := EncodePacket(outgoing, ProtocolMQTT50)
	if err != nil {
		sess.inflightMu.Lock()
		delete(sess.inflightQoS2, packetID)
		sess.inflightMu.Unlock()
		return 0, err
	}
	record := clustermqtt.QoS2OutgoingRecord{
		PacketID: packetID, Sequence: sess.qos2Sequence.Add(1), Stage: clustermqtt.QoS2OutgoingUnsent, SharedFilter: sharedFilter,
		ExpiresAtNS: expiresAt, Publish: persisted,
	}
	ctx, cancel := s.storeContext()
	fenced, err := s.cfg.PersistentStore.RecordQoS2Outgoing(ctx, sess.clientID, sess.epoch, record, nowNS)
	cancel()
	if err != nil || fenced {
		sess.inflightMu.Lock()
		delete(sess.inflightQoS2, packetID)
		sess.inflightMu.Unlock()
		if err != nil {
			return 0, err
		}
		return 0, errors.New("mqtt: session fenced while assigning shared QoS 2 delivery")
	}
	sess.inflightMu.Lock()
	sess.durableQoS2[packetID] = struct{}{}
	if len(sess.pendingQoS2) > 0 || len(sess.qos2Sent) >= int(sess.receiveMaximum) {
		sess.pendingQoS2 = append(sess.pendingQoS2, pendingQoS2Delivery{record: record})
		sess.inflightMu.Unlock()
		return packetID, nil
	}
	// deliveryMu reserves the send position across the durable transition.
	// ACK processing for other packet IDs can still access the in-flight maps.
	sess.inflightMu.Unlock()
	if !s.advanceQoS2Stage(sess, packetID, clustermqtt.QoS2OutgoingPublish) {
		sess.close()
		return packetID, nil
	}
	sess.inflightMu.Lock()
	sess.qos2Sent[packetID] = struct{}{}
	sess.inflightMu.Unlock()
	if err := sess.enqueuePublish(outgoing); err != nil {
		sess.close()
		return packetID, nil
	}
	return packetID, nil
}

// deliverOfflineQoS0 queues a session-queue QoS 0 delivery for the writer,
// which settles it once written. Unlike live QoS 0 it is never dropped: a full
// outbox closes the session as a reliable delivery does, and the caller
// returns the message to the queue.
func deliverOfflineQoS0(sess *clientSession, topic string, payload []byte, rt routed, props *Properties, deliveryID uint64) error {
	pkt := &PublishPacket{Retain: rt.retain, Topic: topic, Properties: *props, Payload: payload, offlineQoS0: deliveryID}
	sess.stamp(pkt, rt.filters)
	sess.inflightMu.Lock()
	sess.offlineQoS0[deliveryID] = struct{}{}
	sess.inflightMu.Unlock()
	if err := sess.enqueuePublish(pkt); err != nil {
		sess.inflightMu.Lock()
		delete(sess.offlineQoS0, deliveryID)
		sess.inflightMu.Unlock()
		return err
	}
	return nil
}

// deliverWindowedToSession applies the connection's Receive Maximum to live,
// offline, and retained copies.
func (s *Server) deliverWindowedToSession(
	sess *clientSession,
	topic string,
	payload []byte,
	qos byte,
	rt routed,
	props *Properties,
	expiresAt int64,
	offline offlineDelivery,
) (uint16, error) {
	if qos == 0 && offline.deliveryID != 0 {
		return 0, deliverOfflineQoS0(sess, topic, payload, rt, props, offline.deliveryID)
	}
	if qos == 0 {
		return s.deliverToSession(sess, topic, payload, qos, rt, props)
	}
	packetID := offline.packetID
	if packetID != 0 {
		if qos != 1 || !sess.reserveQoS1PacketID(packetID) {
			return 0, errDurablePacketIDInUse
		}
	} else {
		packetID = sess.reservePacketID(qos)
	}
	if packetID == 0 {
		return 0, errors.New("mqtt: no packet ID available")
	}
	pkt := &PublishPacket{Dup: offline.dup, QoS: qos, Retain: rt.retain, Topic: topic, PacketID: packetID, Properties: *props, Payload: payload}
	sess.inflightMu.Lock()
	if len(sess.pendingQoS2) > 0 || len(sess.qos2Sent) >= int(sess.receiveMaximum) {
		bytes := publishMemoryBytes(pkt)
		if sess.pendingLiveCount >= defaultOutboxSize || bytes > s.cfg.MaxPacketSize-sess.pendingLiveBytes {
			if qos == 1 {
				delete(sess.inflightQoS1, packetID)
			} else {
				delete(sess.inflightQoS2, packetID)
			}
			sess.inflightMu.Unlock()
			sess.close()
			return 0, errors.New("mqtt: pending live delivery limit exceeded")
		}
		// Held behind the window: stamped when it leaves (refillQoS2Window).
		sess.pendingQoS2 = append(sess.pendingQoS2, pendingQoS2Delivery{packet: pkt, filters: rt.filters, expiresAt: expiresAt, bytes: bytes})
		sess.pendingLiveCount++
		sess.pendingLiveBytes += bytes
		if offline.deliveryID != 0 {
			sess.offlineDeliveries[packetID] = offline
		}
		sess.inflightMu.Unlock()
		return packetID, nil
	}
	sess.qos2Sent[packetID] = struct{}{}
	if offline.deliveryID != 0 {
		sess.offlineDeliveries[packetID] = offline
	}
	sess.inflightMu.Unlock()
	sess.stamp(pkt, rt.filters)
	if err := sess.enqueuePublish(pkt); err != nil {
		sess.inflightMu.Lock()
		delete(sess.qos2Sent, packetID)
		delete(sess.offlineDeliveries, packetID)
		if qos == 1 {
			delete(sess.inflightQoS1, packetID)
		} else {
			delete(sess.inflightQoS2, packetID)
		}
		sess.inflightMu.Unlock()
		return 0, err
	}
	return packetID, nil
}

func (s *Server) resumeQoS2Outgoing(sess *clientSession, records []clustermqtt.QoS2OutgoingRecord) bool {
	records = append([]clustermqtt.QoS2OutgoingRecord(nil), records...)
	slices.SortFunc(records, func(a, b clustermqtt.QoS2OutgoingRecord) int {
		if order := cmp.Compare(a.Sequence, b.Sequence); order != 0 {
			return order
		}
		return cmp.Compare(a.PacketID, b.PacketID)
	})
	for _, record := range records {
		if record.Stage == clustermqtt.QoS2OutgoingPubRel {
			if err := sess.writePacket(&PubRelPacket{PacketID: record.PacketID}); err != nil {
				return false
			}
			continue
		}
		sess.pendingQoS2 = append(sess.pendingQoS2, pendingQoS2Delivery{
			record: record, dup: record.Stage == clustermqtt.QoS2OutgoingPublish,
		})
	}
	refilled, _ := s.refillQoS2Window(sess, true)
	return refilled
}

func (s *Server) advanceQoS2Stage(sess *clientSession, packetID uint16, stage byte) bool {
	ctx, cancel := s.storeContext()
	fenced, err := s.cfg.PersistentStore.AdvanceQoS2Outgoing(ctx, sess.clientID, sess.epoch, packetID, stage, s.cfg.Now().UnixNano())
	cancel()
	return err == nil && !fenced
}

func (s *Server) decodeQoS2Replay(record clustermqtt.QoS2OutgoingRecord, dup bool) *PublishPacket {
	decoded, consumed, err := DecodePacket(record.Publish, ProtocolMQTT50, clustermqtt.MaxCommandBytes)
	if err != nil || consumed != len(record.Publish) {
		return nil
	}
	msg, ok := decoded.(*PublishPacket)
	if !ok || msg.QoS != 2 || msg.PacketID != record.PacketID {
		return nil
	}
	if record.ExpiresAtNS > 0 && msg.Properties.MessageExpiryInterval != nil {
		remainingNS := record.ExpiresAtNS - s.cfg.Now().UnixNano()
		remaining := uint32(0)
		if remainingNS > 0 {
			seconds := remainingNS / int64(time.Second)
			if remainingNS%int64(time.Second) != 0 {
				seconds++
			}
			remaining = clampMessageExpirySeconds(seconds)
		}
		msg.Properties.MessageExpiryInterval = &remaining
	}
	msg.Dup = dup
	return msg
}

//nolint:gocyclo // The send window advances a FIFO state machine with durable rollback at every failure point.
func (s *Server) refillQoS2Window(sess *clientSession, duringResume bool) (ok, offlineDrained bool) {
	for {
		sess.inflightMu.Lock()
		if len(sess.pendingQoS2) == 0 || len(sess.qos2Sent) >= int(sess.receiveMaximum) {
			sess.inflightMu.Unlock()
			return true, offlineDrained
		}
		pending := sess.pendingQoS2[0]
		sess.pendingQoS2[0] = pendingQoS2Delivery{}
		sess.pendingQoS2 = sess.pendingQoS2[1:]
		if pending.packet != nil {
			sess.pendingLiveCount--
			sess.pendingLiveBytes -= pending.bytes
		}
		packetID := pending.record.PacketID
		if pending.packet != nil {
			packetID = pending.packet.PacketID
		}
		sess.inflightMu.Unlock()
		if pending.packet != nil && pending.expiresAt > 0 {
			now := s.cfg.Now().UnixNano()
			if pending.expiresAt <= now {
				drained, err := s.ackOfflineDelivery(sess, packetID)
				offlineDrained = offlineDrained || drained
				if err != nil {
					return false, offlineDrained
				}
				sess.inflightMu.Lock()
				delete(sess.inflightQoS1, packetID)
				delete(sess.inflightQoS2, packetID)
				sess.inflightMu.Unlock()
				continue
			}
			remaining := clampMessageExpirySeconds(max(1, (pending.expiresAt-now)/int64(time.Second)))
			pending.packet.Properties.MessageExpiryInterval = &remaining
		}
		if pending.packet != nil {
			sess.stamp(pending.packet, pending.filters)
		}
		if pending.packet == nil && pending.record.Stage == clustermqtt.QoS2OutgoingUnsent {
			if pending.record.ExpiresAtNS > 0 && pending.record.ExpiresAtNS <= s.cfg.Now().UnixNano() {
				ctx, cancel := s.storeContext()
				fenced, err := s.cfg.PersistentStore.ReleaseQoS2Outgoing(ctx, sess.clientID, sess.epoch, packetID, s.cfg.Now().UnixNano())
				cancel()
				if err != nil || fenced {
					return false, offlineDrained
				}
				sess.inflightMu.Lock()
				delete(sess.inflightQoS2, packetID)
				delete(sess.durableQoS2, packetID)
				sess.inflightMu.Unlock()
				continue
			}
			if !s.advanceQoS2Stage(sess, packetID, clustermqtt.QoS2OutgoingPublish) {
				return false, offlineDrained
			}
			pending.record.Stage = clustermqtt.QoS2OutgoingPublish
		}
		sess.inflightMu.Lock()
		sess.qos2Sent[packetID] = struct{}{}
		sess.inflightMu.Unlock()
		packet := pending.packet
		if packet == nil {
			packet = s.decodeQoS2Replay(pending.record, pending.dup)
			if packet == nil {
				return false, offlineDrained
			}
		}

		// Initial replay precedes live routing and can exceed the outbox
		// depth. After startup, all PUBLISH frames share the writer FIFO.
		var err error
		if duringResume {
			err = sess.writePacket(packet)
		} else {
			err = sess.enqueuePublish(packet)
		}
		if err != nil {
			return false, offlineDrained
		}
	}
}

func isTCP(conn net.Conn) bool {
	_, ok := conn.(*net.TCPConn)
	return ok
}
