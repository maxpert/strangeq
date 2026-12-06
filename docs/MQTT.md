# MQTT support

StrangeQ embeds an opt-in MQTT broker in the server binary. This matrix describes
the broker in v0.16.0 and the current source. Its Raft-backed MQTT store
provides session, retained-message, and Will recovery. See the [quick start](../QUICKSTART.md#mqtt-over-websockets-and-httpsse)
for configuration and user provisioning.

## Support matrix

| Capability | MQTT 3.1.1 | MQTT 5.0 | Notes |
|---|---|---|---|
| TCP and TLS | Supported | Supported | The TCP listener defaults to `127.0.0.1:1883` when enabled. |
| WebSockets and secure WebSockets | Supported | Supported | Enable the separate data-plane listener at `127.0.0.1:8083`. The WebSocket paths are `/mqtt` and `/ws`. The MQTT TLS configuration also applies to this listener. |
| Publish and subscribe at QoS 0, 1, and 2 | Supported | Supported | QoS 0 is best effort. In-flight reconnect guarantees vary by delivery path, as described below. |
| Regular subscriptions and topic wildcards | Supported | Supported | Regular live traffic routes across peers. `+` and `#` are supported in topic filters. |
| Shared subscriptions | StrangeQ extension | Supported | Use `$share/<group>/<filter>`. The accepting broker picks one online member per matched group. Clustered shared routing requires upgraded MQTT peers. |
| Retained messages | Supported | Supported | Replicated retained state supports exact and wildcard replay for regular subscriptions. Shared subscriptions skip retained replay. |
| Persistent session and takeover | `Clean Session=false` | Session Expiry Interval and Clean Start | Session and subscription metadata can be recovered on another node. |
| Offline messages for persistent subscribers | QoS 1 and 2 | QoS 1 and 2 | Durable queues hold deliveries through acknowledgment or expiry. |
| Last Will and Testament | Supported | Supported, including Will Delay Interval | Reconnecting before a delayed Will is due cancels it. Stored Wills can be recovered after broker restart. |
| Topic ACLs and username/password authentication | Supported | Supported | With authentication configured, MQTT clients send credentials in CONNECT. Topic ACLs apply to publishing and delivery. |
| MQTT 5 application properties | — | Selected properties | Includes Message Expiry Interval and application metadata such as User Properties. |
| MQTT 5 enhanced authentication and topic aliases | — | Unavailable | Use CONNECT credentials and full topic names. TLS uses a server certificate. A CONNECT with an Authentication Method gets CONNACK Bad authentication method (`0x8C`), as in RabbitMQ. |

The broker accepts MQTT 3.1.1 and 5.0 protocol levels. MQTT 5 Retain Handling
value `2` suppresses retained replay. Values `0` and `1` both replay
retained messages on regular subscriptions, including re-subscribe.
Subscription Identifiers, Retain As Published, and ordinary-subscription No
Local are parsed and can be stored but are not applied to live routing. The
broker rejects No Local on shared subscriptions.

MQTT 5 CONNECT accepts Request Problem Information, Request Response
Information, and Authentication Data and, like RabbitMQ, does not check their
values. Authentication Data without an Authentication Method is ignored. As
in RabbitMQ, the CONNACK carries no Response Information. The broker sends no
Reason String or User Property outside PUBLISH, so Request Problem
Information `0` needs no change.

MQTT 5 Receive Maximum bounds outgoing QoS 1 and QoS 2 deliveries. The broker
advertises and enforces its receive packet-size limit. The client's
advertised Maximum Packet Size is not used to cap outgoing packets.

### Persistence and replay

- Regular live QoS 1 messages to persistent subscribers enter durable queues
  before delivery. A replay uses the original packet identifier and sets
  `DUP` once the queue has reserved the message for an earlier attempt.
  Previously queued messages remain readable. A message already sent by an
  older build may have a historical packet identifier that cannot be
  reconstructed.
- With `cluster.experimental_assignments: true`, the shard reserves deliveries
  when it commits a publish or subscriber acknowledgment. MQTT reads those
  reservations without a separate queue write, with up to 128 messages in
  flight. The mode requires a fresh journal and matching peer configuration.
- A replacement connection watches its queue when another broker still
  holds reservations or recovery detects excess unacknowledged messages.
  The bounded watch covers two queue-session leases so requeues after a
  gateway crash can trigger delivery without additional publish traffic.
- Ordinary live QoS 2 has the connected-client handshake and offline queueing
  for disconnected persistent sessions. The outgoing handshake for a regular
  live delivery is not persisted across disconnect.
- Persistent shared QoS 2 deliveries can resume with their original packet
  identifier and handshake stage after the broker records the assignment.
  Routing before that point depends on the selected member's availability.
- Durable MQTT queue records store payloads as binary in MessagePack.
  Queues created by io8b and io8c can still deliver their existing JSON records.
- See [clustered MQTT persistence](CLUSTERING.md#clustered-mqtt-persistence)
  for the rolling-upgrade, retry, and Will behavior.

The default MQTT packet limit is 16 MiB, and the initial CONNECT is capped at
64 KiB. With the default queue mode, offline replay reserves up to 16 messages
at a time. Both queue modes honor the client's receive window. The outbound
buffer holds up to 256 publications per session. When it fills, the broker
drops QoS 0 messages and closes the connection for QoS 1 or 2. Cluster limits
include 100,000 sessions, 1,024
subscriptions per session, and 100,000 retained messages with up to 64 MiB of
retained payload data.

### HTTP, SSE, and AMQP bridging

The optional data-plane listener provides HTTP publishing at
`POST /publish`, retained-message queries and deletes under `/retained`,
and Server-Sent Events at `GET /subscribe?filter=...`. The listener accepts HTTP
Basic credentials or a Bearer API key when authentication is configured.
Defaults are a 2 MiB request-body limit and 64 concurrent SSE clients. SSE
uses a live, best-effort stream, like a RabbitMQ MQTT QoS 0 subscriber. A message
is dropped for one SSE client only while that client's socket is still busy and
more than 200 messages are already waiting for it (RabbitMQ's
`mailbox_soft_limit`). Publishers never wait for SSE clients. Drops are counted
in `amqp_mqtt_live_dropped_total`.

Enable `mqtt.bridge_enabled` to use the `mqtt.ingress` and `mqtt.egress`
AMQP topic exchanges. See the [bridge quick start](../QUICKSTART.md#amqpmqtt-bridge)
for routing, permissions, and topic mapping limits.

## RabbitMQ comparison

RabbitMQ 4.4 supports MQTT 3.1, 3.1.1, and 5.0 and implements QoS 0 and 1.
Its MQTT plugin does not implement shared subscriptions and its supplied
retained stores do not replay wildcard matches.
[RabbitMQ MQTT plugin documentation](https://www.rabbitmq.com/docs/mqtt#limitations).

The current [benchmarks](BENCHMARKS.md#rabbitmq-44-head-to-head-december-2026) compare
MQTT 3.1.1 QoS 1 on a 3-node cluster. The earlier
[MQTT 5 head-to-head results](benchmarks/history.md#mqtt-5-head-to-head) compare
ordinary subscriptions at the two shared QoS levels over TCP and WebSockets.
