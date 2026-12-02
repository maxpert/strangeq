# Management API and UI

The optional management listener serves a web UI and an HTTP API that follow a
subset of the RabbitMQ 4.4 management API. It's off by default and binds to
loopback by default. It works on standalone brokers and on Raft brokers (local
or clustered). Raft brokers also get a [cluster view](#cluster-administration) on the
Nodes screen.

Prometheus metrics are served by a separate [telemetry listener](METRICS.md) on
its own port.

## Enabling it

With broker authentication enabled, turn management on with these flags and log
in as a broker user tagged `management`, `monitoring` or `administrator`.

```bash
amqp-server --management \
  --management-address 127.0.0.1 \
  --management-port 15672
```

| Flag | Config key | Default | Description |
|------|-----------|---------|-------------|
| `--management` | `management.enabled` | `false` | Enable the management listener |
| `--management-address` | `management.address` | `127.0.0.1` | Bind address |
| `--management-port` | `management.port` | `15672` | Bind port |

Environment variables work too: `AMQP_MANAGEMENT_ENABLED=true`,
`AMQP_MANAGEMENT_ADDRESS`, `AMQP_MANAGEMENT_PORT` and so on.

For local read-only inspection with broker authentication disabled, add this to
your config and start with `amqp-server --config config.yaml`.

```yaml
management:
  enabled: true
  address: 127.0.0.1
  port: 15672
  authentication: none             # local unauthenticated reads only
```

Open `http://127.0.0.1:15672/`. Unauthenticated topology writes need a separate
opt-in, described [below](#auth-disabled-loopback-only-mode). For an
authenticated deployment, keep the default `authentication: inherit` and use
broker users and permissions. The [sample configuration](../src/amqp-go/config.sample.yaml)
has the full management block.

Config keys can be written in snake_case (`allow_unauthenticated`) or in the
concatenated form the sample file uses (`allowunauthenticated`). Both bind to
the same setting.

## Cluster administration

On a Raft broker, the **Nodes** screen shows the cluster as this broker sees
it: catalog members, the local Raft groups with their leaders, voters and
learners, commit and applied indexes, and when the observation was taken.
Active voter counts come from the leader this broker can see, so other nodes
can show as unknown. `GET /api/strangeq/cluster` returns the same data.

Topology changes made through the API follow the
[cluster-mode limits](CLUSTERING.md#behavior-and-limits). The About screen and
`GET /api/strangeq/version` list which optional features the connected broker
supports.

Use `POST /api/strangeq/cluster/plans` to check an operation before submitting it
to `POST /api/strangeq/cluster/operations`. The operations are `drain_for_upgrade`,
`undrain`, `remove_node`, and `balance_leaders`. For enrollment, follow the
[cluster guide](CLUSTERING.md#start-one-node-add-peers-later). Process lifecycle
stays with your service manager or orchestrator.

The [three-node demo](../src/amqp-go/examples/cluster-demo/README.md) adds
Start and Stop buttons to Nodes for its authenticated administrator. Its local
supervisor restarts its own brokers with their existing identities and data.
Open another broker's management URL before stopping the one serving your tab.
Those buttons exist only in the demo.

## Authentication and authorization

Every request passes two checks after authentication.

1. **Capability check (deny by default).** Protected `/api/*` routes need the
   `read_topology` capability. A principal without it gets **403** on those
   routes, reads included. Session login is public.
2. **Per-resource check.** Reading entities (queues, exchanges, bindings,
   consumers, channels, connections, vhosts, definitions, permissions) also
   needs a permission entry for the requested vhost. This checks access to the
   vhost, not the AMQP read regex. A topology change is checked against the
   broker's configure/write/read permissions for the named resource (see
   [AUTHORIZATION.md](AUTHORIZATION.md)).

### Tags and capabilities

Capabilities come from the broker user's **tags** and from
`management.admin_users`. A user with no tag holds nothing.

| Tag | Capabilities |
|-----|--------------|
| `management` | `read_topology` |
| `monitoring` | `read_topology`, `read_cross_vhost` |
| `policymaker` | `read_topology`, `manage_policies` |
| `administrator` | all six below |
| (username in `admin_users`) | all six below |

The six capabilities are `read_topology`, `read_cross_vhost`, `manage_policies`,
`mutate_topology`, `manage_users` and `close_others_connections`.

### Authentication modes

| Mode | Behavior |
|------|-----------|
| `inherit` (default) | Authenticate against the broker's auth backend. For `amqp-server`, this is the replicated store seeded from the configured auth file. Needs broker authentication, unless `allow_unauthenticated: true` on a loopback bind. |
| `basic` | One principal from `management.basic.username` and `management.basic.password_hash` (a bcrypt hash). `admin: true` grants every capability. |
| `none` | No authentication, loopback only. Every request is the unauthenticated `guest` identity. |

A missing or invalid credential gets **401**, and the reason never tells an
unknown user apart from a wrong password.

Failed logins are counted per client address, for both session login and
HTTP Basic. IPv4 clients are counted by address and IPv6 clients by /64 prefix,
the same grouping the AMQP listener uses. Once a client has
`security.authfailurelimit` failures (5 when it's unset or 0; unlike the AMQP
listener, 0 doesn't turn the limit off here), every further login from that
client gets **429**, even with the right password. The window starts at that
client's first failure and lasts `security.authfailurewindowms` (one minute
when it's 0), so one client's lockout never ends early because of another's
traffic. `Retry-After` is the whole seconds left in the client's window, never
less than 1. The limit is checked before the password. Successful logins don't
count toward it. Each refusal adds to `amqp_management_rate_limited_total` and
to `amqp_management_auth_failures_total{reason="locked_out"}`.

While broker authorization (`security.authorizationenabled`) is off, which is
the default, a non-loopback client gets **403** on every API route except
login, whatever the authentication mode.

### Sessions and CSRF

`POST /api/strangeq/session` creates a server-side session and sets two cookies.

- `SQ_SESSION`: an opaque 128-bit session ID, `HttpOnly`, `SameSite=Strict`,
  and `Secure` under TLS.
- `SQ_CSRF`: a 256-bit CSRF token the UI can read, with the same attributes.

The cookie carries only the session ID. A cookie-authenticated POST, PUT or
DELETE must echo the token in `X-CSRF-Token` and send a matching
`Origin`/`Referer`, or it's refused with **403**. Requests authenticated with
HTTP Basic don't need the token. Sessions are capped by
`session.max_sessions` (oldest evicted first) and expire after
`session.idle_timeout_seconds` of inactivity. Committed Raft user or permission
changes end the affected management sessions. For file-backed embedders,
`ReloadUsers` ends sessions when their auth records change or are removed.

### Client restrictions

- The unauthenticated `guest` identity is loopback only. A cookie created on
  loopback can't be replayed from another address.
- A broker user can carry `loopback_only` (see [AUTHORIZATION.md](AUTHORIZATION.md)).
- `security.allowedhosts` and `security.blockedhosts` apply to management
  clients the same way they apply to AMQP connections.
- `X-Forwarded-For` and `X-Real-IP` are honored only from addresses in
  `management.trusted_proxies`. A trusted proxy that forwards no client address
  is refused.

### Rate limits and audit

- Per-principal limits use fixed one-minute windows:
  `rate_limits.publish`, `get`, `purge` and `declare` (0 means unlimited).
  `rate_limits.definitions_import_seconds` sets the minimum gap between
  definition imports. Refused requests get **429** with `X-RateLimit-*` and
  `Retry-After` headers.
- `limits.max_in_flight` caps concurrent requests. Excess requests get **503**.
- Changes write structured audit records to the broker log. Destructive
  actions (delete, purge, close, import) are logged before they run. The audit
  log is the broker's normal log output, not a durable history, and
  `audit.logfile` isn't used yet.

### Auth-disabled loopback-only mode

With broker authentication off, management can still serve reads on loopback.
Either set `authentication: none`, or keep `authentication: inherit` and set
`allow_unauthenticated: true` with a loopback bind. Every request is then the
unauthenticated `guest` identity. Topology writes also need
`allow_unauthenticated_mutations: true`. Closing connections needs both
`allow_unauthenticated_mutations: true` and `allow_connection_close: true`.

## Configuration reference

### Full `management.*` block

```yaml
management:
  enabled: false                 # off by default
  address: 127.0.0.1             # loopback by default
  port: 15672
  node_name: ""                  # "" -> "amqp-go@" + hostname
  authentication: inherit        # inherit | basic | none

  allow_unauthenticated: false           # loopback reads when broker auth is off
  allow_unauthenticated_mutations: false # loopback topology writes
  allow_connection_close: false          # allow closing connections

  admin_users: []                # usernames granted every capability
  trusted_proxies: []            # CIDRs/IPs allowed to set X-Forwarded-For / X-Real-IP

  basic:
    username: ""
    password_hash: ""            # bcrypt; required when authentication: basic
    admin: false                 # grants every capability
  tls:
    enabled: false
    cert_file: ""
    key_file: ""
    ca_file: ""                  # must stay empty: client certificates aren't supported
  cors:
    allowed_origins: []          # empty = CORS off; "*" is rejected

  session:
    idle_timeout_seconds: 28800
    max_sessions: 1024
  limits:
    max_page_size: 500
    request_timeout_seconds: 30   # 0 turns the per-request deadline off
    max_in_flight: 64
    max_body_bytes: 2097152       # 2 MiB
    max_import_body_bytes: 20971520 # 20 MiB
    max_response_bytes: 4194304   # 4 MiB
    max_name_bytes: 256
  rate_limits:                    # per principal, one-minute window; 0 = unlimited
    publish: 0
    get: 0
    purge: 0
    declare: 0
    definitions_import_seconds: 10
  definitions:                    # import size caps; 0 = unlimited
    max_queues: 0
    max_exchanges: 0
    max_bindings: 0
  async:
    message_threshold: 10000      # purge of a deeper queue runs as a job (202)
    entity_threshold: 1000        # import of more entities runs as a job (202)
    max_jobs: 128
    job_retention_seconds: 3600
  get:
    max_count: 100                # most messages one POST .../get returns
  audit:
    logfile: ""                   # not used yet; audit goes to the broker log
```

### Settings that stop startup

The broker exits at startup instead of running management in an unsafe or
inconsistent state. A disabled listener ignores its `management.*` block.

| Mode | Condition | Result |
|------|-----------|--------|
| `inherit` | broker authentication off and `allow_unauthenticated: false` | refuse |
| `inherit` | broker authentication off, `allow_unauthenticated: true`, and `address` isn't loopback | refuse |
| `basic` | `basic.password_hash` empty or not a valid bcrypt hash | refuse |
| `none` | `address` isn't loopback | refuse |
| any | `port` outside `1..65535` | refuse |
| any | a `trusted_proxies` entry isn't a valid IP or CIDR | refuse |
| any | `limits.max_page_size`, `max_in_flight`, `max_body_bytes`, `max_import_body_bytes`, `max_response_bytes`, `max_name_bytes`, `session.*`, `get.max_count` or `async.max_jobs` below 1 | refuse |
| any | `tls.enabled` without both `tls.cert_file` and `tls.key_file` | refuse |
| TLS enabled | `tls.ca_file` set | refuse: client certificates can't be mapped to users yet |
| any | `cors.allowed_origins` contains `*` or an empty entry | refuse |

**Loopback** means `127.0.0.0/8`, `::1`, the empty string or `localhost`. Any
other hostname counts as non-loopback, because it could resolve anywhere.

At startup the broker also logs `SECURITY WARNING` lines for a non-loopback
bind without TLS, `authentication: none`, `basic.admin: true`, an empty
`basic.username`, `allow_unauthenticated`, `allow_unauthenticated_mutations`
and `allow_connection_close`.

## REST API reference

All endpoints are under `/api` and return compact JSON. Errors look like
`{"error": <token>, "reason": <text>, "request_id": <id>}`, and the reason never
reveals whether a user or resource exists. Successful `GET` responses
carry an `ETag` and honor `If-None-Match` (**304**). `HEAD` isn't supported and
gets **405**. Conditional writes accept a strong `If-Match` (**412** on mismatch).

The status codes below are the notable ones. Any authenticated route can also
return **401** (no or bad credential), **403** (capability or resource check),
**405** (wrong method, with `Allow`), **429** (rate limited) and **503**
(shutting down or broker unavailable).

### Session and identity

| Method | Path | Purpose |
|--------|------|---------|
| POST | `/api/strangeq/session` | Log in. Returns the principal, capabilities and CSRF token and sets the cookies. Public. `200`, `401`, `429`. |
| DELETE | `/api/strangeq/session` | Log out and clear cookies. `204`. |
| GET | `/api/whoami` | The current principal, tags, capabilities and vhost permissions. `200`. |
| GET | `/api/overview` | Totals, top queues by ready depth, and alarms. Raft-backed topology counts are read independently and return `snapshot_coherent: false`. `200`. |
| GET | `/api/strangeq/version` | Product, version, commit, build date, Go version, `api_compatibility`, supported features and the endpoint list. `200`. |
| GET | `/api/strangeq/cluster` | Raft brokers only: the cluster view described [above](#cluster-administration). `200`. |

### Health

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/api/health` | Readiness. `200` (`status: ok` or `alarm`), `503` (`not_ready`). |
| GET | `/api/health/checks` | Every check StrangeQ answers: `is-in-service`, `local-alarms`, `aliveness`, `disk-space`. Always `200`; a failing check shows `status: failed` in the body. |
| GET | `/api/health/checks/{check}` | One check. `200` when it passes, `503` when its status is `failed`, `404` for an unknown name, `501` for checks StrangeQ can't answer (see [differences](#differences-from-rabbitmq)). |

What each check reports:

- `is-in-service`: fails while the broker isn't accepting AMQP connections.
- `local-alarms`: `warning` while a memory or disk alarm is active. It never fails.
- `aliveness`: ok while the AMQP listener is up, failed with `broker is not
  listening` otherwise. It doesn't declare or publish anything.
- `disk-space`: failed with `disk resource alarm active` while the disk alarm is
  raised, including the journal alarm on Raft brokers.

### Metrics

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/api/metrics` | The Prometheus text wrapped as `{"text": "..."}`. `200`; `501` when telemetry is off; `503` (with `Retry-After`) if the scrape fails. |

### Nodes

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/api/nodes` | The local broker as a single node. `200`. |
| GET | `/api/nodes/{name}` | That node. `404` for any other name. |
| POST / DELETE | `/api/nodes/{name}` | `501`: no node operations. |

### Connections

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/api/connections` | List; `?user=` filters. `200`. |
| GET | `/api/connections/username/{user}` | List by user. `200`. |
| GET | `/api/connections/{name}/channels` | Channels on one connection. `404` for an unknown connection. |
| GET | `/api/connections/{name}` | One connection. `404`. |
| DELETE | `/api/connections/{name}` | Close one connection (sends `connection.close` with code 320). `204`, `404`, `403`. |
| DELETE | `/api/connections/username/{user}` | Close every connection of a user. `204`, `403`. |

Connection objects have `secure` and its alias `ssl`, both true only for TLS
connections. `auth_mechanism` names the SASL mechanism used, such as `PLAIN`,
and is empty when authentication is off. SASL `EXTERNAL` isn't supported.

### Channels (read-only)

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/api/channels` | List channels. `200`. |
| GET | `/api/channels/{id}` | One channel. `{id}` is `{connection}:{number}`. A bare number works only when it's unambiguous. `404`. |

### Consumers

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/api/consumers` | List consumers; `?queue=` and `?connection=` filter. `200`. |
| GET | `/api/consumers/{vhost}` | Consumers in the vhost. `404` for an unknown vhost. |

### Exchanges

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/api/exchanges` | List; `?type=` filters. `200`. |
| PUT | `/api/exchanges/{vhost}/{name}` | Declare. `201` created, `204` same declaration again, `400` different settings, `412` `If-Match`. |
| DELETE | `/api/exchanges/{vhost}/{name}` | Delete; `?if-unused=`. `204`, `400` in use, `403` built-in exchange, `404`. |
| GET | `/api/exchanges/{vhost}/{name}/bindings/{direction}` | `{direction}` is `source` or `destination`. `404`. |
| POST | `/api/exchanges/{vhost}/{name}/publish` | Publish a message (`properties`, `routing_key`, `payload`, `payload_encoding`). `200 {routed}`; `400`; `413` too large; `503` queue backpressure. |
| GET | `/api/exchanges/{vhost}/{name}` | One exchange. `404`. |

### Queues

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/api/queues` | Summary list; `?durable=`, `?has_consumers=`, `?non_empty=`, `?disable_stats=`, `?enable_queue_totals=`. `200`. |
| GET | `/api/queues/detailed` | Full queue records. `200`. |
| GET | `/api/queues/{vhost}` | Full records for the vhost. `404` for an unknown vhost. |
| GET | `/api/queues/{vhost}/{name}` | One queue. `404`. |
| GET | `/api/queues/{vhost}/{name}/bindings` | Bindings to the queue. `404`. |
| PUT | `/api/queues/{vhost}/{name}` | Declare. `201`/`204`/`400`/`412`. |
| POST | `/api/queues/{vhost}` | Create. An empty name gets a server-generated `amq.gen.*` name. Returns `Location`. `201`, `400`. |
| DELETE | `/api/queues/{vhost}/{name}` | Delete; `?if-empty=`/`?if-unused=` (hyphenated only). `204`, `400` condition not met, `404`. |
| DELETE | `/api/queues/{vhost}/{name}/contents` | Purge. `204`; `202` and a job when the queue holds more than `async.message_threshold` messages; `404`. |
| POST | `/api/queues/{vhost}/{name}/get` | Fetch messages with `basic.get` (`count`, `ackmode`, `encoding`, `truncate`). `200`, `400`, `404`. |

### Bindings

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/api/bindings` | List; `?source=` and `?destination=` are exact filters. `200`; `501` if the broker can't list bindings. |
| GET | `/api/bindings/{vhost}` | Same, for one vhost. `200`; `404` for an unknown vhost; `501`. |
| POST | `/api/bindings/{vhost}/e/{source}/{dtype}/{destination}` | Create a binding. `{dtype}` is `q` (queue) or `e` (exchange). Returns `Location` with the properties key. `201`, `400`, `404`. |
| DELETE | `/api/bindings/{vhost}/e/{source}/{dtype}/{destination}/{props}` | Delete by percent-decoded `properties_key`. `204`, `404`, `501`. |

### Vhosts

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/api/vhosts` | The single vhost `/`. `200`. |
| GET | `/api/vhosts/{name}` | `200` for `/`, `404` otherwise. |
| PUT | `/api/vhosts/{name}` | `501`: only one vhost exists. |
| DELETE | `/api/vhosts/{name}` | `409` for `/` (it's the only one); `501` otherwise. |
| GET | `/api/vhosts/{vhost}/permissions` | Permissions in the vhost. `200`. |
| GET | `/api/vhosts/{vhost}/topic-permissions` | Topic permissions in the vhost. Needs `manage_users`. `200`. |
| GET | `/api/vhosts/{vhost}/connections` | Connections in the vhost. `200`. |

### Users and permissions

User and permission reads and definitions exports use the live Raft auth store
when available. A file-backed embedded listener supports reads and returns
`501` on user or permission mutations.

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/api/users` | List users (name, hashing_algorithm, has_password, tags; never the hash). Needs `manage_users`. `200`, `403`. |
| GET | `/api/users/{name}` | One user. Needs `manage_users`. `200`, `404`. |
| GET | `/api/users/{user}/permissions` | A user's vhost permissions. Needs `manage_users`. `200`. |
| GET | `/api/permissions` | All permission records. Needs `manage_users`. `200`. |
| GET | `/api/permissions/{vhost}/{user}` | One permission record. Needs `manage_users`. `200`, `404`. |
| GET | `/api/topic-permissions` | All topic permissions, one `{user, vhost, exchange, write, read, topic_acls}` per user holding MQTT topic ACLs. Needs `manage_users`. `200`. |
| GET | `/api/topic-permissions/{vhost}/{user}` | One user's topic permission. `200`, `404` when the user has none. |
| GET | `/api/users/{user}/topic-permissions` | A user's topic permissions (a list of zero or one). `200`. |
| PUT / DELETE | `/api/topic-permissions/{vhost}/{user}` | Set or delete the user's MQTT topic ACLs from `write`/`read` topic filters or an ordered `topic_acls` list. Needs `manage_users`. |
| PUT / DELETE | `/api/users/{name}` | Create, update, or delete a Raft user. The body takes `password`, or `password_hash` with an optional `hashing_algorithm` (RabbitMQ module name; default SHA-256). As in RabbitMQ, a PUT with neither leaves the user with no password. Needs `manage_users`. |
| PUT / DELETE | `/api/permissions/{vhost}/{user}` | Set or delete the user's AMQP permission triple. Needs `manage_users`. |
| POST | `/api/auth/hash_password` | Hash a password in RabbitMQ's default form (salted SHA-256), for use as `password_hash`. Needs `manage_users`. |
| PUT / DELETE | `/api/strangeq/auth/users/{name}` | Provision a user with inline AMQP permissions and MQTT topic ACLs, or delete a user. Needs `manage_users`. |

Topic permissions are StrangeQ's MQTT topic ACLs, which belong to the user, not
to a vhost. Reads report the vhost `/` and the exchange `amq.topic`, the
exchange MQTT publishes through. `write` is the first allowing publish (or all)
filter and `read` the first allowing subscribe (or all) filter, empty when there
is none; `topic_acls` always carries the full ordered allow/deny set.

### Definitions

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/api/definitions` | Export the topology: vhosts, exchanges, queues and bindings, plus users, permissions and `topic_permissions` if the caller holds `manage_users`. As in RabbitMQ, each user carries `password_hash`, `hashing_algorithm`, `tags` and `limits`. `200`, `503`. |
| GET | `/api/definitions/{vhost}` | Same, for one vhost. `404` for an unknown vhost. |
| POST | `/api/definitions` | Import; `?dry_run=true` shows the plan without changing anything. `200` with the result and any skipped or failed items; `202` and a job above `async.entity_threshold`; `400` bad JSON; `403` without `mutate_topology`; `429`; `503`. Imports aren't atomic. Users are created or overwritten from `password_hash` and `hashing_algorithm` and can log in; permissions and `topic_permissions` are set for the `/` vhost. Without a Raft auth store, users, permissions and topic permissions are skipped. |
| POST | `/api/definitions/{vhost}` | Same, for one vhost. `404` for an unknown vhost. |

### Jobs

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/api/strangeq/jobs/{id}` | Poll a background job (`purge`, `definitions_import`). `200`, `404`. |

### MQTT (admin control plane)

When the embedded MQTT broker is enabled (`mqtt.enabled: true`), the management
listener (`15672`) exposes operator endpoints under `/api/strangeq/mqtt/*`
(returning `501` when MQTT is disabled):

| Method | Path | Purpose |
|--------|------|---------|
| POST | `/api/strangeq/mqtt/publish` | Publish an MQTT message (`topic`, `payload`, `payload_encoding`, `qos`, `retain`). `200`, `400`, `403`, `413`, `429`. |
| GET | `/api/strangeq/mqtt/retained` | List retained messages (`?prefix=` filter, subject to MQTT topic ACLs). `200`. |
| DELETE | `/api/strangeq/mqtt/retained/{topic}` | Clear a retained message for `{topic}`. `204`, `400`, `403`. |
| GET | `/api/strangeq/mqtt/clients` | List connected MQTT clients and their subscriptions. `200`. |
| DELETE | `/api/strangeq/mqtt/clients/{clientid}` | Disconnect an MQTT client by ClientID. `204`, `404`. |
| GET | `/api/strangeq/mqtt/subscribe` | Stream live messages matching `?filter=` over Server-Sent Events (`text/event-stream`). `200`, `400`, `403`, `503`. |

> **Network separation:** Keep the Management listener (`15672`) restricted to
> internal/ops networks. Public or IoT WebSocket (`GET /mqtt`, `GET /ws`) and
> HTTP/SSE (`POST /publish`, `GET /retained`, `DELETE /retained/{topic}`,
> `GET /subscribe?filter=...`) traffic belongs on the dedicated MQTT data-plane
> listener (`mqtt.ws_enabled: true`, `mqtt.ws_address` default `127.0.0.1:8083`),
> which mounts zero management or admin routes.

### Empty and not-implemented routes

These routes exist so RabbitMQ tools get a clear answer instead of a 404.
Reads return **`200 []`** and writes return **`501`**.

`/api/policies`, `/api/operator-policies`, `/api/parameters`, `/api/global-parameters`,
`/api/feature-flags`, `/api/deprecated-features`, `/api/deprecated-features/used`,
`/api/vhost-limits`, `/api/user-limits`, `/api/federation-links` and `/api/shovels`. Writes to
`/api/vhost-limits/{vhost}/{name}` and `/api/user-limits/{user}/{name}` also
return `501`.

`POST /api/strangeq/rebalance` returns **501**. The API can't move cluster
placement.

## The UI

The UI is served at `/` on the management listener, and every screen has its
own URL. It uses the same `/api/*` endpoints with the same permission checks,
and shows broker data as plain text.

| Screen | Route | Contents |
|--------|-------|----------|
| Overview | `/` | Health indicator, alarm banners, totals for connections, channels, queues, consumers and exchanges, and the top queues by ready messages. Refreshes every 2 s while visible. |
| Connections | `/connections` | Filter and sort, an `SSL` badge on TLS connections, Close per row. |
| Connection detail | `/connections/{name}` | Connection fields (including `SSL` and `auth_mechanism`) and its channels. |
| Channels | `/channels`, `/channels/{id}` | Read-only list and detail. There's no close-channel action. |
| Consumers | `/consumers` | Consumer list. |
| Exchanges | `/exchanges` | List, filter by type, declare. |
| Exchange detail | `/exchanges/{name}` | Fields, source and destination bindings, publish. |
| Queues | `/queues` | List, filter, declare. |
| Queue detail | `/queues/{name}` | Counts, bindings, get, purge, delete. |
| Bindings | `/bindings` | List, create and delete bindings. |
| Nodes | `/nodes` | On a standalone broker, the single node. On a Raft broker, the [cluster view](#cluster-administration). |
| Users & Permissions | `/users`, `/permissions` | Read-only. |
| Definitions | `/definitions` | Export as a download, and import with a dry-run preview that lists skipped sections. |
| About | `/about` | Version, commit, API compatibility, supported features and the known differences from RabbitMQ. |
| Metrics | `/metrics` | The Metrics tab (below). |

### Metrics tab

The `/metrics` screen reads `GET /api/metrics` on the same listener, so it
needs telemetry enabled (`telemetry.enabled` or `--enable-telemetry`). It shows:

- vital-stat tiles grouped into Throughput, Topology and Health. A tile shows a
  dash when its metric isn't present and `0` when the metric reports zero. The
  full-flush tile raises an alarm only under `barrier` durability.
- a searchable browser over every metric family.
- the raw text (`?view=raw`).
- rates computed from two samples, with a pause control.

A notice counts any tiles whose value is unknown. See [METRICS.md](METRICS.md)
for what each metric means. The three-node demo serves its metrics through the
management port.

## Differences from RabbitMQ

StrangeQ implements a subset of the RabbitMQ management API and UI.

- **Vhosts.** Only `/` exists. Creating one returns `501` and deleting `/`
  returns `409`.
- **Node operations.** `/api/nodes` describes the local broker. Use the StrangeQ
  [cluster operations](#cluster-administration) for Raft membership changes.
- **Federation and shovels.** Not implemented. Reads return `200 []`, writes `501`.
- **Plugins.** No plugin support. The UI has no plugins screen.
- **Policies, parameters, global parameters, feature flags, deprecated
  features, vhost limits, user limits.** Not implemented. Reads return
  `200 []`, writes `501`.
- **Users and permissions.** Runtime changes require the Raft auth store.
- **Queue types.** Declaring a queue through the API with a `type` other than
  `classic` returns `400`.
- **Health checks.** `virtual-hosts`, `node-is-quorum-critical`,
  `ready-to-serve-clients`, `port-listener`, `protocol-listener`,
  `below-node-connection-limit` and `certificate-expiration` return `501`
  instead of a made-up `200`. The `ready-to-serve-clients` reply points to
  `GET /api/health` for readiness.
- **Channels.** Read-only, with no close-channel operation.
- **Two `/metrics` paths.** On the telemetry listener, `/metrics` is the
  unauthenticated Prometheus text. On the management listener, `/metrics` is
  the UI screen.
- **Message rates.** Rate fields aren't reported in API responses. The Metrics
  tab computes rates from Prometheus counters instead.
- **Connection security.** `secure`/`ssl` reflect the TLS transport. The SASL
  mechanism is reported separately as `auth_mechanism`. `PLAIN` over a plain
  socket isn't encrypted.

The About screen lists these at runtime, and `GET /api/strangeq/version` reports
which optional features the broker supports.

## Reaching the UI

Start the broker with `--management` (or `management.enabled: true`). Startup
prints the listener URL.

```
Management API listening on http://127.0.0.1:15672
  Version:  http://127.0.0.1:15672/api/strangeq/version
  Overview: http://127.0.0.1:15672/api/overview
```

Open `http://127.0.0.1:15672/` in a browser. The listener binds to loopback by
default. To expose it, set a non-loopback `management.address`, enable
`management.tls`, and read the startup security warnings first.
