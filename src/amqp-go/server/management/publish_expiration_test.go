package management

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

// RabbitMQ's management publish goes through a channel, so a malformed
// expiration closes it with 406 and the API answers 400 with
// "<code> <reply text>" (rabbit_mgmt_wm_exchange_publish.erl bad/3,
// rabbit_mgmt_util.erl bad_request_exception/4). Captured from
// rabbitmq:4.4.0 with rabbitmq_management: POST
// /api/exchanges/%2F/amq.default/publish with {"expiration":"abc"} answers
// 400 {"error":"bad_request","reason":"406 PRECONDITION_FAILED - invalid
// expiration 'abc': no_integer"} and stores nothing.
func TestPublish_MalformedExpirationIs400(t *testing.T) {
	e := basicEnv(t, true, nil)
	e.declareQueue(t, "exp-q", queueDeclareRequest{Durable: true})
	for expiration, reason := range map[string]string{
		"abc": "no_integer",
		"":    "no_integer",
		"5x":  `{leftover_string,"x"}`,
		"-1":  "{value_negative,-1}",
	} {
		body := e.jsonBody(t, publishRequest{RoutingKey: "exp-q", Payload: "x", Properties: map[string]interface{}{"expiration": expiration}})
		rec := e.do(http.MethodPost, "/api/exchanges/%2F/amq.default/publish", body, basicAuthHeader())
		wantStatus(t, rec, http.StatusBadRequest)
		var got struct{ Error, Reason string }
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
		require.Equal(t, "bad_request", got.Error, expiration)
		require.Equal(t, "406 PRECONDITION_FAILED - invalid expiration '"+expiration+"': "+reason, got.Reason, expiration)
	}
	body := e.jsonBody(t, publishRequest{RoutingKey: "exp-q", Payload: "x", Properties: map[string]interface{}{"expiration": "1000"}})
	wantStatus(t, e.do(http.MethodPost, "/api/exchanges/%2F/amq.default/publish", body, basicAuthHeader()), http.StatusOK)
	require.EqualValues(t, 1, e.srv.Broker.GetQueues()["exp-q"].MessageCount.Load(), "only the valid publish was stored")
}

// The management publish checks in RabbitMQ's order, captured from
// rabbitmq:4.4.0 (pf3 probes M01-M16):
//  1. a missing exchange is 404 exchange_not_found, before the body is read
//     (rabbit_mgmt_wm_exchange_publish.erl resource_exists/2);
//  2. the properties, in #'P_basic'{} field order: a non-string is
//     ["not_string",Key], a non-integer delivery_mode/priority/timestamp is
//     ["not_int",Key] (rabbit_mgmt_format:to_basic_properties/1), before the
//     payload encoding;
//  3. the channel: an internal exchange (403), then the expiration (406),
//     then the user_id header (406).
func TestPublish_ChecksInRabbitMQOrder(t *testing.T) {
	e := basicEnv(t, true, nil)
	e.declareQueue(t, "ord-q", queueDeclareRequest{Durable: true})
	require.NoError(t, e.srv.Broker.DeclareExchange("ord.int", "fanout", true, false, true, nil))
	cases := []struct {
		name, exchange, body string
		status               int
		reason               any
	}{
		{"missing exchange before a bad expiration", "ord.none",
			`{"routing_key":"x","payload":"p","payload_encoding":"string","properties":{"expiration":"abc"}}`,
			http.StatusNotFound, "exchange_not_found"},
		{"missing exchange before the body", "ord.none", `{not json`, http.StatusNotFound, "exchange_not_found"},
		{"numeric expiration", "amq.default",
			`{"routing_key":"ord-q","payload":"p","payload_encoding":"string","properties":{"expiration":5}}`,
			http.StatusBadRequest, []any{"not_string", "expiration"}},
		{"null expiration", "amq.default",
			`{"routing_key":"ord-q","payload":"p","payload_encoding":"string","properties":{"expiration":null}}`,
			http.StatusBadRequest, []any{"not_string", "expiration"}},
		{"properties before an internal exchange", "ord.int",
			`{"routing_key":"x","payload":"p","payload_encoding":"string","properties":{"expiration":5}}`,
			http.StatusBadRequest, []any{"not_string", "expiration"}},
		{"properties in record order", "amq.default",
			`{"routing_key":"ord-q","payload":"p","payload_encoding":"string","properties":{"expiration":5,"content_type":5}}`,
			http.StatusBadRequest, []any{"not_string", "content_type"}},
		{"delivery_mode before expiration", "amq.default",
			`{"routing_key":"ord-q","payload":"p","payload_encoding":"string","properties":{"delivery_mode":"2","expiration":5}}`,
			http.StatusBadRequest, []any{"not_int", "delivery_mode"}},
		{"expiration before user_id", "amq.default",
			`{"routing_key":"ord-q","payload":"p","payload_encoding":"string","properties":{"user_id":5,"expiration":5}}`,
			http.StatusBadRequest, []any{"not_string", "expiration"}},
		{"a float priority is not an integer", "amq.default",
			`{"routing_key":"ord-q","payload":"p","payload_encoding":"string","properties":{"priority":5.0}}`,
			http.StatusBadRequest, []any{"not_int", "priority"}},
		{"timestamp", "amq.default",
			`{"routing_key":"ord-q","payload":"p","payload_encoding":"string","properties":{"timestamp":"1"}}`,
			http.StatusBadRequest, []any{"not_int", "timestamp"}},
		{"properties before the payload encoding", "amq.default",
			`{"routing_key":"ord-q","payload":"p","payload_encoding":"bogus","properties":{"expiration":5}}`,
			http.StatusBadRequest, []any{"not_string", "expiration"}},
		{"a malformed expiration before a foreign user_id", "amq.default",
			`{"routing_key":"ord-q","payload":"p","payload_encoding":"string","properties":{"user_id":"nobody","expiration":"abc"}}`,
			http.StatusBadRequest, "406 PRECONDITION_FAILED - invalid expiration 'abc': no_integer"},
		// Live pf4 probe against rabbitmq:4.4.0 as guest gave the same text
		// with 'guest' (rabbit_channel.erl check_user_id_header/2).
		{"a foreign user_id", "amq.default",
			`{"routing_key":"ord-q","payload":"p","payload_encoding":"string","properties":{"user_id":"nobody"}}`,
			http.StatusBadRequest, "406 PRECONDITION_FAILED - user_id property set to 'nobody' but authenticated user was 'admin'"},
		{"internal exchange before a bad expiration", "ord.int",
			`{"routing_key":"x","payload":"p","payload_encoding":"string","properties":{"expiration":"abc"}}`,
			http.StatusBadRequest, "403 ACCESS_REFUSED - cannot publish to internal exchange 'ord.int' in vhost '/'"},
	}
	for _, c := range cases {
		rec := e.do(http.MethodPost, "/api/exchanges/%2F/"+c.exchange+"/publish", []byte(c.body), basicAuthHeader())
		require.Equal(t, c.status, rec.Code, "%s: %s", c.name, rec.Body.String())
		var got struct {
			Error  string
			Reason any
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got), c.name)
		require.Equal(t, c.reason, got.Reason, c.name)
	}
	require.Zero(t, e.srv.Broker.GetQueues()["ord-q"].MessageCount.Load(), "nothing refused was stored")
	body := `{"routing_key":"ord-q","payload":"p","payload_encoding":"string","properties":{"expiration":"60000","priority":5,"delivery_mode":2,"timestamp":1,"user_id":"admin"}}`
	wantStatus(t, e.do(http.MethodPost, "/api/exchanges/%2F/amq.default/publish", []byte(body), basicAuthHeader()), http.StatusOK)
	require.EqualValues(t, 1, e.srv.Broker.GetQueues()["ord-q"].MessageCount.Load())
}
