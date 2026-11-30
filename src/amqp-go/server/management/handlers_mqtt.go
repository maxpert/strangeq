package management

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"
	"unicode/utf8"

	"github.com/maxpert/amqp-go/mqtt"
)

// MQTTBridge is the optional MQTT broker surface injected via Options.MQTT.
// Satisfied directly by *mqtt.Server.
type MQTTBridge interface {
	PublishInternal(topic string, payload []byte, qos uint8, retain bool) int
	RetainedStore() *mqtt.RetainedStore
	ClientViews() []mqtt.ClientView
	KickClient(clientID string) bool
	SubscribeEphemeral(filter string, bufSize int) (<-chan mqtt.LiveMessage, func(), error)
}

type mqttResultPublisher interface {
	PublishInternalResult(topic string, payload []byte, qos uint8, retain bool) (int, error)
}

// mqttAuthorizer is an optional interface satisfied by authenticators that
// enforce per-topic MQTT ACLs (such as *auth.RaftAuthenticator).
type mqttAuthorizer interface {
	AuthorizeMQTT(username, clientID, action, topic string, qos uint8, retain bool) bool
}

type mqttPublishRequest struct {
	Topic           string `json:"topic"`
	Payload         string `json:"payload"`
	PayloadEncoding string `json:"payload_encoding"`
	QoS             uint8  `json:"qos"`
	Retain          bool   `json:"retain"`
}

type mqttPublishResponse struct {
	Published bool   `json:"published"`
	Topic     string `json:"topic"`
	Delivered int    `json:"delivered"`
	Retained  bool   `json:"retained"`
}

type mqttRetainedView struct {
	Topic           string `json:"topic"`
	Payload         string `json:"payload"`
	PayloadEncoding string `json:"payload_encoding"`
	PayloadBytes    int    `json:"payload_bytes"`
	QoS             uint8  `json:"qos"`
	TimestampUnixNS int64  `json:"timestamp_unix_ns"`
	ExpiresAtUnixNS int64  `json:"expires_at_unix_ns,omitempty"`
}

type mqttClientView struct {
	ClientID      string   `json:"client_id"`
	Username      string   `json:"username"`
	ProtocolLevel byte     `json:"protocol_level"`
	KeepAlive     uint16   `json:"keep_alive"`
	RemoteAddr    string   `json:"remote_addr"`
	ConnectedAt   string   `json:"connected_at"`
	Subscriptions []string `json:"subscriptions"`
}

type mqttSSEMessage struct {
	Topic           string `json:"topic"`
	Payload         string `json:"payload"`
	PayloadEncoding string `json:"payload_encoding"`
	QoS             uint8  `json:"qos"`
	TimestampUnixNS int64  `json:"timestamp_unix_ns"`
}

func (s *Server) mqttAuthz() mqttAuthorizer {
	if s.opts.Authenticator == nil {
		return nil
	}
	ma, _ := s.opts.Authenticator.(mqttAuthorizer)
	return ma
}

func encodeMQTTPayload(raw []byte) (payload, encoding string) {
	if utf8.Valid(raw) {
		return string(raw), "utf8"
	}
	return base64.StdEncoding.EncodeToString(raw), "base64"
}

func flushResponse(w http.ResponseWriter) {
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
		return
	}
	if rw, ok := w.(*responseRecorder); ok {
		if f, ok := rw.ResponseWriter.(http.Flusher); ok {
			f.Flush()
		}
	}
}

// POST /api/strangeq/mqtt/publish
func (s *Server) hMQTTPublish(w http.ResponseWriter, r *http.Request) {
	if s.opts.MQTT == nil {
		s.writeAPIError(w, r, errNotImpl("MQTT broker is not enabled"))
		return
	}
	p := principalFrom(r)
	if !s.publishLimit.allow(p.Name) {
		setRateLimitHeaders(w, s.publishLimit, p.Name)
		s.writeAPIError(w, r, apiErr(http.StatusTooManyRequests, errRateLimited,
			"publish rate limit exceeded", withHeader("Retry-After", "1")))
		return
	}
	setRateLimitHeaders(w, s.publishLimit, p.Name)

	body, aerr := s.readBodyLimited(r, s.mcfg.Limits.MaxBodyBytes)
	if aerr != nil {
		s.writeAPIError(w, r, aerr)
		return
	}
	var req mqttPublishRequest
	if err := json.Unmarshal(body, &req); err != nil {
		s.writeAPIError(w, r, errBad("invalid JSON body"))
		return
	}
	if !mqtt.IsValidTopicName(req.Topic) {
		s.writeAPIError(w, r, errBad("invalid MQTT topic name"))
		return
	}
	if req.QoS > 2 {
		s.writeAPIError(w, r, errBad("qos must be 0, 1, or 2"))
		return
	}

	var payload []byte
	switch req.PayloadEncoding {
	case "", "utf8", "string":
		payload = []byte(req.Payload)
	case "base64":
		decoded, err := base64.StdEncoding.DecodeString(req.Payload)
		if err != nil {
			s.writeAPIError(w, r, errBad("payload is not valid base64"))
			return
		}
		payload = decoded
	default:
		s.writeAPIError(w, r, errBad("payload_encoding must be utf8 or base64"))
		return
	}

	maxSize := int64(s.cfg.Server.MaxMessageSize)
	if maxSize > 0 && int64(len(payload)) > maxSize {
		s.auditMutation(r, "mqtt_topic", req.Topic, "publish", http.StatusRequestEntityTooLarge)
		s.writeAPIError(w, r, newAPIError(http.StatusRequestEntityTooLarge, errPayloadTooLarge,
			"payload exceeds server.maxmessagesize; nothing was published"))
		return
	}

	if p.Unauthenticated && !s.mcfg.AllowUnauthenticatedMutations {
		aerr := errRefused("unauthenticated management mutations are disabled (management.allow_unauthenticated_mutations)")
		s.auditMutation(r, "mqtt_topic", req.Topic, "publish", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}
	if ma := s.mqttAuthz(); ma != nil {
		if !ma.AuthorizeMQTT(p.Name, "", "publish", req.Topic, req.QoS, req.Retain) {
			s.auditMutation(r, "mqtt_topic", req.Topic, "publish", http.StatusForbidden)
			s.writeAPIError(w, r, errRefused("MQTT publish not authorized for topic"))
			return
		}
	} else if aerr := s.requireCapability(p, capMutate); aerr != nil {
		s.auditMutation(r, "mqtt_topic", req.Topic, "publish", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}

	delivered := 0
	if publisher, ok := s.opts.MQTT.(mqttResultPublisher); ok {
		var publishErr error
		delivered, publishErr = publisher.PublishInternalResult(req.Topic, payload, req.QoS, req.Retain)
		if publishErr != nil {
			s.writeAPIError(w, r, errUnavailableMsg("MQTT publish failed"))
			return
		}
	} else {
		delivered = s.opts.MQTT.PublishInternal(req.Topic, payload, req.QoS, req.Retain)
	}
	s.sink.ManagementMessagePublished(len(payload))
	s.auditMutation(r, "mqtt_topic", req.Topic, "publish", http.StatusOK)
	s.writeJSON(w, r, http.StatusOK, mqttPublishResponse{
		Published: true,
		Topic:     req.Topic,
		Delivered: delivered,
		Retained:  req.Retain && len(payload) > 0,
	})
}

// GET /api/strangeq/mqtt/retained[?filter=...]
func (s *Server) hMQTTRetainedList(w http.ResponseWriter, r *http.Request) {
	if s.opts.MQTT == nil {
		s.writeAPIError(w, r, errNotImpl("MQTT broker is not enabled"))
		return
	}
	store := s.opts.MQTT.RetainedStore()
	if store == nil {
		s.writeJSON(w, r, http.StatusOK, []mqttRetainedView{})
		return
	}

	filter := r.URL.Query().Get("filter")
	nowNS := time.Now().UnixNano()
	var msgs []mqtt.RetainedMessage
	if filter == "" {
		msgs = store.List(nowNS)
	} else {
		if !mqtt.IsValidTopicFilter(filter) {
			s.writeAPIError(w, r, errBad("invalid MQTT topic filter"))
			return
		}
		msgs = store.Match(filter, nowNS)
	}

	p := principalFrom(r)
	ma := s.mqttAuthz()
	out := make([]mqttRetainedView, 0, len(msgs))
	for _, m := range msgs {
		if ma != nil && !ma.AuthorizeMQTT(p.Name, "", "subscribe", m.Topic, m.QoS, false) {
			continue
		}
		pl, enc := encodeMQTTPayload(m.Payload)
		out = append(out, mqttRetainedView{
			Topic:           m.Topic,
			Payload:         pl,
			PayloadEncoding: enc,
			PayloadBytes:    len(m.Payload),
			QoS:             m.QoS,
			TimestampUnixNS: m.TimestampUnixNS,
			ExpiresAtUnixNS: m.ExpiresAtUnixNS,
		})
	}
	s.writeJSON(w, r, http.StatusOK, out)
}

// DELETE /api/strangeq/mqtt/retained/{topic}
func (s *Server) hMQTTRetainedDelete(w http.ResponseWriter, r *http.Request) {
	if s.opts.MQTT == nil {
		s.writeAPIError(w, r, errNotImpl("MQTT broker is not enabled"))
		return
	}
	topic := pathValue(endpointLabel(r), r.URL.EscapedPath(), "topic")
	if !mqtt.IsValidTopicName(topic) {
		s.writeAPIError(w, r, errBad("invalid MQTT topic name"))
		return
	}

	p := principalFrom(r)
	if p.Unauthenticated && !s.mcfg.AllowUnauthenticatedMutations {
		aerr := errRefused("unauthenticated management mutations are disabled (management.allow_unauthenticated_mutations)")
		s.auditMutation(r, "mqtt_retained", topic, "delete", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}
	if ma := s.mqttAuthz(); ma != nil {
		if !ma.AuthorizeMQTT(p.Name, "", "publish", topic, 0, true) {
			s.auditMutation(r, "mqtt_retained", topic, "delete", http.StatusForbidden)
			s.writeAPIError(w, r, errRefused("MQTT retained delete not authorized for topic"))
			return
		}
	} else if aerr := s.requireCapability(p, capMutate); aerr != nil {
		s.auditMutation(r, "mqtt_retained", topic, "delete", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}

	if aerr := s.auditDestructive(r, "mqtt_retained", topic, "delete", 0); aerr != nil {
		s.writeAPIError(w, r, aerr)
		return
	}

	store := s.opts.MQTT.RetainedStore()
	if store == nil || !store.Delete(topic) {
		s.auditMutation(r, "mqtt_retained", topic, "delete", http.StatusNotFound)
		s.writeAPIError(w, r, errNotFoundMsg("retained message not found"))
		return
	}
	s.auditMutation(r, "mqtt_retained", topic, "delete", http.StatusNoContent)
	w.WriteHeader(http.StatusNoContent)
}

// GET /api/strangeq/mqtt/clients
func (s *Server) hMQTTClientsList(w http.ResponseWriter, r *http.Request) {
	if s.opts.MQTT == nil {
		s.writeAPIError(w, r, errNotImpl("MQTT broker is not enabled"))
		return
	}
	views := s.opts.MQTT.ClientViews()
	out := make([]mqttClientView, 0, len(views))
	for _, v := range views {
		subs := v.Subscriptions
		if subs == nil {
			subs = []string{}
		}
		connectedAt := ""
		if !v.ConnectedAt.IsZero() {
			connectedAt = v.ConnectedAt.UTC().Format(time.RFC3339Nano)
		}
		out = append(out, mqttClientView{
			ClientID:      v.ClientID,
			Username:      v.Username,
			ProtocolLevel: v.ProtocolLevel,
			KeepAlive:     v.KeepAlive,
			RemoteAddr:    v.RemoteAddr,
			ConnectedAt:   connectedAt,
			Subscriptions: subs,
		})
	}
	s.writeJSON(w, r, http.StatusOK, out)
}

// DELETE /api/strangeq/mqtt/clients/{clientid}
func (s *Server) hMQTTClientKick(w http.ResponseWriter, r *http.Request) {
	if s.opts.MQTT == nil {
		s.writeAPIError(w, r, errNotImpl("MQTT broker is not enabled"))
		return
	}
	clientID := pathValue(endpointLabel(r), r.URL.EscapedPath(), "clientid")
	if clientID == "" {
		s.writeAPIError(w, r, errBad("clientid is required"))
		return
	}

	p := principalFrom(r)
	if aerr := s.requireCapability(p, capManageUsers); aerr != nil {
		s.auditMutation(r, "mqtt_client", clientID, "kick", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}

	if aerr := s.auditDestructive(r, "mqtt_client", clientID, "kick", 0); aerr != nil {
		s.writeAPIError(w, r, aerr)
		return
	}

	if !s.opts.MQTT.KickClient(clientID) {
		s.auditMutation(r, "mqtt_client", clientID, "kick", http.StatusNotFound)
		s.writeAPIError(w, r, errNotFoundMsg("MQTT client not found"))
		return
	}
	s.auditMutation(r, "mqtt_client", clientID, "kick", http.StatusNoContent)
	w.WriteHeader(http.StatusNoContent)
}

// GET /api/strangeq/mqtt/subscribe?topic=...
func (s *Server) hMQTTSubscribe(w http.ResponseWriter, r *http.Request) {
	if s.opts.MQTT == nil {
		s.writeAPIError(w, r, errNotImpl("MQTT broker is not enabled"))
		return
	}
	filter := r.URL.Query().Get("topic")
	if !mqtt.IsValidTopicFilter(filter) {
		s.writeAPIError(w, r, errBad("invalid or missing topic filter"))
		return
	}

	p := principalFrom(r)
	ma := s.mqttAuthz()
	if ma != nil && !ma.AuthorizeMQTT(p.Name, "", "subscribe", filter, 0, false) {
		s.writeAPIError(w, r, errRefused("MQTT subscribe not authorized for topic filter"))
		return
	}

	select {
	case s.sseSem <- struct{}{}:
		defer func() { <-s.sseSem }()
	default:
		s.writeAPIError(w, r, apiErr(http.StatusServiceUnavailable, errUnavailable,
			"too many concurrent MQTT SSE streams", withHeader("Retry-After", "1")))
		return
	}

	ch, cancel, err := s.opts.MQTT.SubscribeEphemeral(filter, 64)
	if err != nil {
		s.writeAPIError(w, r, errBad(err.Error()))
		return
	}
	defer cancel()

	// Disable the listener's per-response WriteTimeout so long-lived SSE
	// streams are not severed after 10s. httptest.ResponseRecorder returns
	// http.ErrNotSupported, which we ignore.
	if err := http.NewResponseController(w).SetWriteDeadline(time.Time{}); err != nil && !errors.Is(err, http.ErrNotSupported) {
		_ = err
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, ": connected\n\n")
	flushResponse(w)

	shutdownCh := s.shutdownSignal()
	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case <-shutdownCh:
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			if ma != nil && !ma.AuthorizeMQTT(p.Name, "", "subscribe", msg.Topic, msg.QoS, false) {
				continue
			}
			pl, enc := encodeMQTTPayload(msg.Payload)
			raw, err := marshalCompact(mqttSSEMessage{
				Topic:           msg.Topic,
				Payload:         pl,
				PayloadEncoding: enc,
				QoS:             msg.QoS,
				TimestampUnixNS: msg.TimestampUnixNS,
			})
			if err != nil {
				continue
			}
			if _, err := io.WriteString(w, "event: message\ndata: "+string(raw)+"\n\n"); err != nil {
				return
			}
			flushResponse(w)
		}
	}
}
