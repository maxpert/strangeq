package mqtt

import (
	"bufio"
	"cmp"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/interfaces"
)

// Authenticator validates MQTT client credentials and enforces per-topic ACLs.
// Satisfied directly by *auth.RaftAuthenticator.
type Authenticator interface {
	Authenticate(username, password string) (*interfaces.User, error)
	AuthorizeMQTT(username, clientID, action, topic string, qos uint8, retain bool) bool
}

// Config configures an MQTT Server.
type Config struct {
	Address        string
	TLSConfig      *tls.Config
	MaxPacketSize  int
	KeepAliveGrace float64
	ConnectTimeout time.Duration
	WriteTimeout   time.Duration
	Authenticator  Authenticator
	Now            func() time.Time
}

func (c *Config) withDefaults() Config {
	out := *c
	if out.Address == "" {
		out.Address = ":1883"
	}
	if out.MaxPacketSize <= 0 {
		out.MaxPacketSize = DefaultMaxPacketSize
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
	// consumers cannot block route() or cause cross-client deadlocks.
	defaultOutboxSize = 256
)

type willMessage struct {
	Topic      string
	Payload    []byte
	QoS        byte
	Retain     bool
	Properties Properties
}

type clientSession struct {
	conn          net.Conn
	reader        *bufio.Reader
	writeMu       sync.Mutex
	writeTimeout  time.Duration
	protocolLevel byte
	clientID      string
	username      string
	keepAlive     uint16
	connectedAt   time.Time
	will          *willMessage

	suppressWill atomic.Bool

	subMu         sync.Mutex
	closed        bool
	subscriptions map[string]byte

	outbox    chan *PublishPacket
	done      chan struct{}
	closeOnce sync.Once
	writerWg  sync.WaitGroup

	pktID atomic.Uint32

	// Inbound QoS 2 packet IDs awaiting PUBREL (read-loop owned).
	qos2Inbound map[uint16]struct{}

	// Outbound in-flight packet IDs (shared between publishers and read loop).
	inflightMu      sync.Mutex
	inflightQoS1    map[uint16]struct{}
	inflightQoS2    map[uint16]struct{}
	inflightQoS2Rel map[uint16]struct{}
}

func (c *clientSession) nextPacketID() uint16 {
	for {
		v := uint16(c.pktID.Add(1))
		if v != 0 {
			return v
		}
	}
}

func (c *clientSession) writePacket(pkt Packet) error {
	raw, err := EncodePacket(pkt, c.protocolLevel)
	if err != nil {
		return err
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.writeTimeout > 0 {
		_ = c.conn.SetWriteDeadline(time.Now().Add(c.writeTimeout))
	}
	_, err = c.conn.Write(raw)
	return err
}

func (c *clientSession) startWriter() {
	c.writerWg.Add(1)
	go func() {
		defer c.writerWg.Done()
		for {
			select {
			case <-c.done:
				return
			case pkt := <-c.outbox:
				if err := c.writePacket(pkt); err != nil {
					c.close()
					return
				}
			}
		}
	}()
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

	select {
	case <-c.done:
		return net.ErrClosed
	case c.outbox <- pkt:
		return nil
	default:
		// Outbox full: drop QoS 0 messages, or disconnect slow consumer for QoS 1/2.
		if pkt.QoS == 0 {
			return nil
		}
		c.close()
		return errors.New("mqtt: client outbox full")
	}
}

func (c *clientSession) subscribe(trie *TopicTrie, filter string, qos byte) bool {
	c.subMu.Lock()
	defer c.subMu.Unlock()
	if c.closed {
		return false
	}
	trie.Subscribe(c.clientID, filter, qos)
	c.subscriptions[filter] = qos
	return true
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
}

// LiveMessage represents a live MQTT publish delivered to an ephemeral
// in-process subscriber (e.g. HTTP SSE).
type LiveMessage struct {
	Topic           string
	Payload         []byte
	QoS             uint8
	Retain          bool
	TimestampUnixNS int64
}

type ephemeralSub struct {
	id     uint64
	filter string
	ch     chan LiveMessage
}

// Server is a standalone MQTT 3.1.1 and 5.0 TCP/TLS broker server.
type Server struct {
	cfg      Config
	trie     *TopicTrie
	retained *RetainedStore

	lnMu     sync.Mutex
	listener net.Listener
	closed   atomic.Bool

	clientsMu sync.RWMutex
	clients   map[string]*clientSession
	conns     map[net.Conn]struct{}

	ephMu   sync.RWMutex
	ephSubs map[uint64]*ephemeralSub
	ephSeq  atomic.Uint64

	clientSeq atomic.Uint64
	wg        sync.WaitGroup
}

// NewServer creates a new MQTT Server with the given configuration.
func NewServer(cfg Config) *Server {
	return &Server{
		cfg:      cfg.withDefaults(),
		trie:     NewTopicTrie(),
		retained: NewRetainedStore(),
		clients:  make(map[string]*clientSession),
		conns:    make(map[net.Conn]struct{}),
		ephSubs:  make(map[uint64]*ephemeralSub),
	}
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
		close(sub.ch)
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

// KickClient forcefully disconnects a live client by clientID (e.g. for live HTTP
// revocation). Returns true if the client was connected.
func (s *Server) KickClient(clientID string) bool {
	s.clientsMu.RLock()
	c, ok := s.clients[clientID]
	s.clientsMu.RUnlock()
	if !ok {
		return false
	}
	c.suppressWill.Store(true)
	if c.protocolLevel == ProtocolMQTT50 {
		_ = c.writePacket(&DisconnectPacket{ReasonCode: ReasonAdministrativeAction})
	}
	c.close()
	return true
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
		})
	}
	s.clientsMu.RUnlock()

	slices.SortFunc(out, func(a, b ClientView) int {
		return cmp.Compare(a.ClientID, b.ClientID)
	})
	return out
}

// PublishInternal publishes a message from an in-process producer (e.g. the
// HTTP MQTT data plane or AMQP bridge) directly into the MQTT broker, updating
// the retained store if retain is true and routing to all matching MQTT and
// ephemeral subscribers. It returns the number of matched deliveries.
func (s *Server) PublishInternal(topic string, payload []byte, qos uint8, retain bool) int {
	if !IsValidTopicName(topic) || qos > 2 {
		return 0
	}
	cp := append([]byte(nil), payload...)
	s.applyRetain(topic, cp, qos, retain, Properties{})
	return s.route(topic, cp, qos, Properties{})
}

// SubscribeEphemeral registers an in-process subscriber for live publishes
// matching filter (e.g. for HTTP SSE streaming). It returns a receive-only
// channel and an idempotent unsubscribe function that unregisters the
// subscriber and closes the channel.
func (s *Server) SubscribeEphemeral(filter string, bufSize int) (<-chan LiveMessage, func(), error) {
	if !IsValidTopicFilter(filter) {
		return nil, nil, fmt.Errorf("mqtt: invalid topic filter %q", filter)
	}
	if bufSize <= 0 {
		bufSize = 64
	}
	id := s.ephSeq.Add(1)
	sub := &ephemeralSub{
		id:     id,
		filter: filter,
		ch:     make(chan LiveMessage, bufSize),
	}

	s.ephMu.Lock()
	if s.closed.Load() {
		s.ephMu.Unlock()
		close(sub.ch)
		return sub.ch, func() {}, nil
	}
	s.ephSubs[id] = sub
	s.ephMu.Unlock()

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			s.ephMu.Lock()
			if cur, ok := s.ephSubs[id]; ok && cur == sub {
				delete(s.ephSubs, id)
				close(sub.ch)
			}
			s.ephMu.Unlock()
		})
	}
	return sub.ch, cancel, nil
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
		conn:            conn,
		reader:          br,
		writeTimeout:    s.cfg.WriteTimeout,
		protocolLevel:   level,
		clientID:        clientID,
		username:        connectPkt.Username,
		keepAlive:       connectPkt.KeepAlive,
		connectedAt:     s.cfg.Now(),
		subscriptions:   make(map[string]byte),
		outbox:          make(chan *PublishPacket, defaultOutboxSize),
		done:            make(chan struct{}),
		qos2Inbound:     make(map[uint16]struct{}),
		inflightQoS1:    make(map[uint16]struct{}),
		inflightQoS2:    make(map[uint16]struct{}),
		inflightQoS2Rel: make(map[uint16]struct{}),
	}
	if connectPkt.WillFlag {
		sess.will = &willMessage{
			Topic:      connectPkt.WillTopic,
			Payload:    append([]byte(nil), connectPkt.WillPayload...),
			QoS:        connectPkt.WillQoS,
			Retain:     connectPkt.WillRetain,
			Properties: connectPkt.WillProperties.Clone(),
		}
	}

	// Register session and handle ClientID session takeover cleanly WITHOUT firing old LWT.
	s.clientsMu.Lock()
	if s.closed.Load() {
		s.clientsMu.Unlock()
		return
	}
	old := s.clients[clientID]
	s.clients[clientID] = sess
	s.clientsMu.Unlock()

	if old != nil {
		old.suppressWill.Store(true)
		old.unsubscribeAll(s.trie)
		if old.protocolLevel == ProtocolMQTT50 {
			_ = old.writePacket(&DisconnectPacket{ReasonCode: ReasonSessionTakenOver})
		}
		old.close()
	}

	sess.startWriter()

	graceful := false
	defer func() {
		sess.unsubscribeAll(s.trie)
		sess.close()
		sess.writerWg.Wait()

		s.clientsMu.Lock()
		if s.clients[clientID] == sess {
			delete(s.clients, clientID)
		}
		s.clientsMu.Unlock()

		if !graceful && !sess.suppressWill.Load() && sess.will != nil {
			s.publishWill(sess)
		}
	}()

	// Send CONNACK.
	connAck := &ConnAckPacket{
		SessionPresent: false,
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

	// Main packet read loop.
	for {
		if sess.keepAlive > 0 {
			timeout := time.Duration(float64(sess.keepAlive) * s.cfg.KeepAliveGrace * float64(time.Second))
			_ = conn.SetReadDeadline(time.Now().Add(timeout))
		} else {
			_ = conn.SetReadDeadline(time.Time{})
		}

		pkt, err := ReadPacket(sess.reader, level, s.cfg.MaxPacketSize)
		if err != nil {
			return
		}

		switch p := pkt.(type) {
		case *PingReqPacket:
			if err := sess.writePacket(&PingRespPacket{}); err != nil {
				return
			}
		case *DisconnectPacket:
			if level == ProtocolMQTT50 && p.ReasonCode == ReasonDisconnectWithWill {
				graceful = false
			} else {
				graceful = true
			}
			return
		case *PublishPacket:
			if !s.handlePublish(sess, p) {
				return
			}
		case *PubAckPacket:
			sess.inflightMu.Lock()
			delete(sess.inflightQoS1, p.PacketID)
			sess.inflightMu.Unlock()
		case *PubRecPacket:
			sess.inflightMu.Lock()
			delete(sess.inflightQoS2, p.PacketID)
			sess.inflightQoS2Rel[p.PacketID] = struct{}{}
			sess.inflightMu.Unlock()
			if err := sess.writePacket(&PubRelPacket{PacketID: p.PacketID}); err != nil {
				return
			}
		case *PubRelPacket:
			_, found := sess.qos2Inbound[p.PacketID]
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
			delete(sess.inflightQoS2Rel, p.PacketID)
			sess.inflightMu.Unlock()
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

func (s *Server) handlePublish(sess *clientSession, p *PublishPacket) bool {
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
		s.applyRetain(p.Topic, p.Payload, p.QoS, p.Retain, p.Properties)
		s.route(p.Topic, p.Payload, p.QoS, p.Properties)
		return true

	case 1:
		s.applyRetain(p.Topic, p.Payload, p.QoS, p.Retain, p.Properties)
		s.route(p.Topic, p.Payload, p.QoS, p.Properties)
		return sess.writePacket(&PubAckPacket{PacketID: p.PacketID, ReasonCode: ReasonSuccess}) == nil

	case 2:
		// QoS 2 exactly-once deduplication: only deliver on first receipt of PacketID.
		if _, dup := sess.qos2Inbound[p.PacketID]; !dup {
			sess.qos2Inbound[p.PacketID] = struct{}{}
			s.applyRetain(p.Topic, p.Payload, p.QoS, p.Retain, p.Properties)
			s.route(p.Topic, p.Payload, p.QoS, p.Properties)
		}
		return sess.writePacket(&PubRecPacket{PacketID: p.PacketID, ReasonCode: ReasonSuccess}) == nil

	default:
		return false
	}
}

func (s *Server) handleSubscribe(sess *clientSession, p *SubscribePacket) bool {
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
		if !sess.subscribe(s.trie, sub.TopicFilter, grantedQoS) {
			return false
		}
		reasonCodes[i] = grantedQoS

		// MQTT 5.0 §4.8.2: retained messages are NOT sent for shared subscriptions.
		if !isShared && sub.RetainHandling != 2 {
			for _, msg := range s.retained.Match(filter, nowNS) {
				qos := min(msg.QoS, grantedQoS)
				if s.cfg.Authenticator != nil && !s.cfg.Authenticator.AuthorizeMQTT(sess.username, sess.clientID, "subscribe", msg.Topic, qos, false) {
					continue
				}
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
		if err := s.deliverToSession(sess, item.msg.Topic, item.msg.Payload, item.qos, true, props); err != nil {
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

func (s *Server) applyRetain(topic string, payload []byte, qos byte, retain bool, props Properties) {
	if !retain {
		return
	}
	nowNS := s.cfg.Now().UnixNano()
	var expiresAt int64
	if props.MessageExpiryInterval != nil && *props.MessageExpiryInterval > 0 {
		expiresAt = nowNS + int64(*props.MessageExpiryInterval)*int64(time.Second)
	}
	s.retained.Set(topic, RetainedMessage{
		Topic:           topic,
		Payload:         payload,
		QoS:             qos,
		Properties:      props,
		TimestampUnixNS: nowNS,
		ExpiresAtUnixNS: expiresAt,
	})
}

func (s *Server) publishWill(sess *clientSession) {
	w := sess.will
	if w == nil {
		return
	}
	if s.cfg.Authenticator != nil {
		if !s.cfg.Authenticator.AuthorizeMQTT(sess.username, sess.clientID, "publish", w.Topic, w.QoS, w.Retain) {
			return
		}
	}
	s.applyRetain(w.Topic, w.Payload, w.QoS, w.Retain, w.Properties)
	s.route(w.Topic, w.Payload, w.QoS, w.Properties)
}

func (s *Server) route(topic string, payload []byte, pubQoS byte, props Properties) int {
	delivered := 0
	matches := s.trie.Match(topic)
	if len(matches) > 0 {
		s.clientsMu.RLock()
		targets := make([]struct {
			sess *clientSession
			qos  byte
		}, 0, len(matches))
		for _, m := range matches {
			if c, ok := s.clients[m.ClientID]; ok {
				targets = append(targets, struct {
					sess *clientSession
					qos  byte
				}{sess: c, qos: min(pubQoS, m.QoS)})
			}
		}
		s.clientsMu.RUnlock()

		for _, t := range targets {
			if s.cfg.Authenticator != nil && !s.cfg.Authenticator.AuthorizeMQTT(t.sess.username, t.sess.clientID, "subscribe", topic, t.qos, false) {
				continue
			}
			if err := s.deliverToSession(t.sess, topic, payload, t.qos, false, props); err == nil {
				delivered++
			}
		}
	}

	s.ephMu.RLock()
	if len(s.ephSubs) > 0 {
		nowNS := s.cfg.Now().UnixNano()
		for _, sub := range s.ephSubs {
			if !matchTopicFilter(sub.filter, topic) {
				continue
			}
			msg := LiveMessage{
				Topic:           topic,
				Payload:         append([]byte(nil), payload...),
				QoS:             pubQoS,
				TimestampUnixNS: nowNS,
			}
			select {
			case sub.ch <- msg:
				delivered++
			default:
				// Drop on slow ephemeral subscriber so broker routing never blocks.
			}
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
	fLevels := strings.Split(filter, "/")
	tLevels := strings.Split(topic, "/")

	for i := 0; i < len(fLevels); i++ {
		fl := fLevels[i]
		if fl == "#" {
			return true
		}
		if i >= len(tLevels) {
			return false
		}
		if fl != "+" && fl != tLevels[i] {
			return false
		}
	}
	if len(tLevels) == len(fLevels) {
		return true
	}
	// Trailing "/#" matches parent level (already handled when i == len(tLevels)
	// and fLevels[i] == "#"). Check that case explicitly when loop ended early.
	return false
}

func (s *Server) deliverToSession(sess *clientSession, topic string, payload []byte, qos byte, retain bool, props Properties) error {
	pkt := &PublishPacket{
		QoS:        qos,
		Retain:     retain,
		Topic:      topic,
		Properties: props,
		Payload:    payload,
	}
	switch qos {
	case 1:
		pkt.PacketID = sess.nextPacketID()
		sess.inflightMu.Lock()
		sess.inflightQoS1[pkt.PacketID] = struct{}{}
		sess.inflightMu.Unlock()
	case 2:
		pkt.PacketID = sess.nextPacketID()
		sess.inflightMu.Lock()
		sess.inflightQoS2[pkt.PacketID] = struct{}{}
		sess.inflightMu.Unlock()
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
		return err
	}
	return nil
}
