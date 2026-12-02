package management

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/maxpert/amqp-go/config"
	"github.com/stretchr/testify/require"
)

// rmqTransientNonexclReason is the management API reason captured from
// rabbitmq:4.4.0 with rabbitmq_management enabled: PUT /api/queues/%2F/q with
// {} or {"durable":false} answers 400 {"error":"bad_request","reason":<this>}.
// The reason is the bare explanation (rabbit_mgmt_util.erl direct_request/6
// bad_request(Explanation)), uncut and without the INTERNAL_ERROR prefix.
const rmqTransientNonexclReason = "Feature `transient_nonexcl_queues` is deprecated.\n" +
	"By default, this feature is not permitted anymore.\n" +
	"The feature will be removed from a future major RabbitMQ version, regardless of the configuration; actual version to be determined.\n" +
	"To continue using this feature when it is not permitted by default, set the following parameter in your configuration:\n" +
	"    \"deprecated_features.permit.transient_nonexcl_queues = true\""

func TestQueuePut_TransientNonexclRefused(t *testing.T) {
	e := newEnv(t, true, func(c *config.AMQPConfig) { c.Management.AllowUnauthenticatedMutations = true })
	for _, body := range []string{`{}`, `{"durable":false}`, `{"durable":false,"auto_delete":true}`} {
		rec := e.do(http.MethodPut, "/api/queues/%2F/tnx", []byte(body), basicAuthHeader())
		wantStatus(t, rec, http.StatusBadRequest)
		var got struct{ Error, Reason string }
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
		require.Equal(t, "bad_request", got.Error, "body %s", body)
		require.Equal(t, rmqTransientNonexclReason, got.Reason, "body %s", body)
	}
	require.NotContains(t, e.srv.Broker.GetQueues(), "tnx")
	wantStatus(t, e.do(http.MethodPut, "/api/queues/%2F/tnx", []byte(`{"durable":true}`), basicAuthHeader()), http.StatusCreated)
}

func TestQueuePut_TransientNonexclPermitted(t *testing.T) {
	e := newEnv(t, true, func(c *config.AMQPConfig) {
		c.Management.AllowUnauthenticatedMutations = true
		c.DeprecatedFeatures.Permit.TransientNonexclQueues = true
	})
	wantStatus(t, e.do(http.MethodPut, "/api/queues/%2F/tnx", []byte(`{}`), basicAuthHeader()), http.StatusCreated)
	q := e.srv.Broker.GetQueues()["tnx"]
	require.NotNil(t, q)
	require.False(t, q.Durable)
}

// A definitions queue without "durable" is durable, as in RabbitMQ
// (rabbit_definitions.erl add_queue_int/3: maps:get(durable, Queue, true)).
func TestDefinitionsImport_QueueDurableDefaultsTrue(t *testing.T) {
	e := basicEnv(t, true, nil)
	rec := importDefs(t, e, "", []byte(`{"queues":[{"name":"defq","vhost":"/","auto_delete":false,"arguments":{}}]}`), nil)
	require.Less(t, rec.Code, 300, "import: %s", rec.Body.String())
	q := e.srv.Broker.GetQueues()["defq"]
	require.NotNil(t, q, "imported queue exists")
	require.True(t, q.Durable)
}

// A definitions queue that would be a new transient non-exclusive queue is
// skipped, not failed, and the import succeeds. Captured from rabbitmq:4.4.0:
// POST /api/definitions with a durable=false queue answers 204 and the queue
// does not exist (rabbit_definitions.erl add_queue_int/3 ignores the declare's
// protocol_error result).
func TestDefinitionsImport_TransientNonexclQueueSkipped(t *testing.T) {
	e := basicEnv(t, true, nil)
	rec := importDefs(t, e, "", []byte(`{"queues":[{"name":"tq","vhost":"/","durable":false},{"name":"dq","vhost":"/","durable":true}]}`), nil)
	require.Less(t, rec.Code, 300, "import: %s", rec.Body.String())
	res := decode[defsImportResponse](t, rec)
	require.Empty(t, res.Failed, "a refused transient queue is not a failure")
	require.Len(t, res.Skipped, 1)
	require.Equal(t, "tq", res.Skipped[0].Name)
	require.NotContains(t, e.srv.Broker.GetQueues(), "tq")
	require.Contains(t, e.srv.Broker.GetQueues(), "dq")

	permitted := basicEnv(t, true, func(c *config.AMQPConfig) { c.DeprecatedFeatures.Permit.TransientNonexclQueues = true })
	rec = importDefs(t, permitted, "", []byte(`{"queues":[{"name":"tq","vhost":"/","durable":false}]}`), nil)
	require.Less(t, rec.Code, 300, "import: %s", rec.Body.String())
	require.Contains(t, permitted.srv.Broker.GetQueues(), "tq", "the permit lets the import create it")
}

// A management declare has no connection to own the queue, so RabbitMQ
// computes Durable = DurableDeclare andalso not ExclusiveDeclare and never
// makes the queue exclusive (rabbit_channel.erl queue.declare). Captured from
// rabbitmq:4.4.0 (pf3 Q1-Q4): both exclusive PUTs are refused as transient
// non-exclusive queues, an exclusive redeclare of a durable queue is a durable
// mismatch, and the stored arguments carry the default x-queue-type.
func TestQueuePut_ExclusiveHasNoOwner(t *testing.T) {
	e := basicEnv(t, true, nil)
	for _, body := range []string{`{"durable":false,"exclusive":true}`, `{"durable":true,"exclusive":true}`} {
		rec := e.do(http.MethodPut, "/api/queues/%2F/excl-q", []byte(body), basicAuthHeader())
		wantStatus(t, rec, http.StatusBadRequest)
		require.Equal(t, rmqTransientNonexclReason, decode[errorEnvelope](t, rec).Reason, body)
	}
	require.Nil(t, e.srv.Broker.GetQueues()["excl-q"], "nothing was created")

	wantStatus(t, e.do(http.MethodPut, "/api/queues/%2F/durable-q", []byte(`{"durable":true}`), basicAuthHeader()), http.StatusCreated)
	rec := e.do(http.MethodPut, "/api/queues/%2F/durable-q", []byte(`{"durable":true,"exclusive":true}`), basicAuthHeader())
	wantStatus(t, rec, http.StatusBadRequest)
	require.Equal(t, "inequivalent arg 'durable' for queue 'durable-q' in vhost '/': received 'false' but current is 'true'",
		decode[errorEnvelope](t, rec).Reason)

	var q struct {
		Exclusive bool           `json:"exclusive"`
		Arguments map[string]any `json:"arguments"`
	}
	got := e.do(http.MethodGet, "/api/queues/%2F/durable-q", nil, basicAuthHeader())
	wantStatus(t, got, http.StatusOK)
	require.NoError(t, json.Unmarshal(got.Body.Bytes(), &q))
	require.False(t, q.Exclusive)
	require.Equal(t, map[string]any{"x-queue-type": "classic"}, q.Arguments, "the default queue type is stored")
}

// The definitions import declares with no owner too, so `exclusive` is
// ignored: a transient one is skipped as transient non-exclusive and a durable
// one is created durable and not exclusive (rabbit_definitions.erl
// add_queue_int/3; live pf3 D1, D2).
func TestDefinitionsImport_ExclusiveIsIgnored(t *testing.T) {
	e := basicEnv(t, true, nil)
	doc := definitionsImportRequest{Queues: []map[string]any{
		{"name": "defs-excl-t", "durable": false, "exclusive": true},
		{"name": "defs-excl-d", "durable": true, "exclusive": true},
	}}
	res := decode[defsImportResponse](t, importDefs(t, e, "", e.jsonBody(t, doc), nil))
	require.Empty(t, res.Failed)
	require.True(t, containsName(res, res.Skipped, "queue", "defs-excl-t"), "skipped: %+v", res.Skipped)
	require.Nil(t, e.srv.Broker.GetQueues()["defs-excl-t"])
	q := e.srv.Broker.GetQueues()["defs-excl-d"]
	require.NotNil(t, q)
	require.True(t, q.Durable)
	require.False(t, q.Exclusive, "a definitions queue has no owner")
}

// A quorum queue's unsupported flags are a 400 with RabbitMQ's text through
// PUT, and a skip, not a failure, in a definitions import, which drops the
// declare's protocol_error result (rabbit_definitions.erl add_queue_int/3).
// The import ignores the queue's "type" field. Captured from rabbitmq:4.4.0
// (pf5 mprobe5 m3, d2, d3; pf4 t1, d2).
func TestQuorumQueueProperties_PutRefusesAndImportSkips(t *testing.T) {
	e := basicEnv(t, true, nil)
	rec := e.do(http.MethodPut, "/api/queues/%2F/m3", []byte(`{"durable":true,"auto_delete":true,"arguments":{"x-queue-type":"quorum"}}`), basicAuthHeader())
	wantStatus(t, rec, http.StatusBadRequest)
	var got struct{ Error, Reason string }
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
	require.Equal(t, "bad_request", got.Error)
	require.Equal(t, "invalid property 'auto-delete' for queue 'm3' in vhost '/'", got.Reason)
	require.NotContains(t, e.srv.Broker.GetQueues(), "m3")

	rec = importDefs(t, e, "", []byte(`{"queues":[`+
		`{"name":"d2","vhost":"/","durable":true,"auto_delete":true,"arguments":{"x-queue-type":"quorum"}},`+
		`{"name":"d3","vhost":"/","durable":true,"auto_delete":false,"arguments":{"x-queue-type":"quorum"}},`+
		`{"name":"d4","vhost":"/","durable":true,"type":"quorum","arguments":{}}]}`), nil)
	require.Less(t, rec.Code, 300, "import: %s", rec.Body.String())
	res := decode[defsImportResponse](t, rec)
	require.Empty(t, res.Failed, "a refused quorum queue is not a failure")
	require.Len(t, res.Skipped, 1)
	require.Equal(t, "d2", res.Skipped[0].Name)
	require.NotContains(t, e.srv.Broker.GetQueues(), "d2")
	require.Contains(t, e.srv.Broker.GetQueues(), "d3")
	require.Equal(t, "classic", e.srv.Broker.GetQueues()["d4"].Arguments["x-queue-type"], "the import ignores \"type\", as RabbitMQ's does")
}

// A stream queue is refused through PUT and skipped by an import exactly as an
// unknown queue type is: StrangeQ has no streams yet.
func TestStreamQueueType_PutRefusesAndImportTreatsAsUnknown(t *testing.T) {
	e := basicEnv(t, true, nil)
	rec := e.do(http.MethodPut, "/api/queues/%2F/s1", []byte(`{"durable":true,"arguments":{"x-queue-type":"stream"}}`), basicAuthHeader())
	wantStatus(t, rec, http.StatusBadRequest)
	var got struct{ Error, Reason string }
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
	require.Equal(t, "bad_request", got.Error)
	require.Equal(t, "invalid arg 'x-queue-type' for queue 's1' in vhost '/': \"unsupported queue type 'stream'\"", got.Reason)
	require.NotContains(t, e.srv.Broker.GetQueues(), "s1")

	rec = importDefs(t, e, "", []byte(`{"queues":[`+
		`{"name":"s2","vhost":"/","durable":true,"arguments":{"x-queue-type":"stream"}},`+
		`{"name":"s3","vhost":"/","durable":true,"arguments":{"x-queue-type":"bogus"}}]}`), nil)
	res := decode[defsImportResponse](t, rec)
	require.NotContains(t, e.srv.Broker.GetQueues(), "s2")
	require.NotContains(t, e.srv.Broker.GetQueues(), "s3")
	require.Equal(t, len(res.Failed)+len(res.Skipped), 2, "both are refused: %s", rec.Body.String())
	for _, list := range [][]defsResult{res.Failed, res.Skipped} {
		if len(list) != 0 {
			require.Len(t, list, 2, "stream is refused as the unknown type is: %s", rec.Body.String())
		}
	}
}
