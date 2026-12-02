# Authorization

StrangeQ uses RabbitMQ-style authorization: per-user, per-vhost permission triples.
It works the same in standalone mode, on the single-node Raft journal and in a
cluster.

The `amqp-server` executable uses Raft for runtime credentials and permissions.
On startup with an empty auth store, it can import a JSON auth file of password
hashes. An embedded server can also use a file authenticator directly.

Passwords are stored the way RabbitMQ stores them: `base64(salt ++
H(salt ++ password))` with a 4-byte random salt. `hashing_algorithm` names the
hash function with RabbitMQ's module names: `rabbit_password_hashing_sha256`
(the default, and what an absent `hashing_algorithm` means),
`rabbit_password_hashing_sha512` or `rabbit_password_hashing_md5`. A new user
created with a plain password gets the SHA-256 form, so hashes move between
StrangeQ and RabbitMQ in either direction. Existing bcrypt hashes (`$2a$`,
`$2b$`) are still accepted and verified as bcrypt, but each login then costs a
bcrypt comparison. Reset those passwords to move the users to the default form.
The SASL mechanisms are `PLAIN` and `ANONYMOUS`.

## Permission Model

Each user has a set of **virtual host permissions**, one per vhost. Each vhost permission is a triple of regular expressions:

| Permission | Operations |
|---|---|
| **configure** | Creating or destroying resources (declare/delete exchange/queue) |
| **write** | Publishing to exchanges, purging queues, binding destinations |
| **read** | Consuming/getting from queues, binding sources |

Each regex pattern is matched against the resource name. Patterns are **unanchored** (Go regexp default), so use `^...$` to restrict matches. An empty pattern denies all operations for that action.

### Operation → Permission Mapping

| AMQP Operation | configure | write | read |
|----------------|-----------|-------|------|
| exchange.declare | exchange | | |
| exchange.delete | exchange | | |
| exchange.bind | | exchange (dest) | exchange (src) |
| exchange.unbind | | exchange (dest) | exchange (src) |
| queue.declare | queue | | |
| queue.delete | queue | | |
| queue.bind | | queue | exchange |
| queue.unbind | | queue | exchange |
| basic.publish | | exchange | |
| basic.consume | | | queue |
| basic.get | | | queue |
| queue.purge | | queue | |

### Default Exchange

The AMQP default exchange (empty name) is mapped to `amq.default` for permission checks. This matches RabbitMQ behavior. Declaring or deleting the default exchange is itself refused with **403 (access-refused)** before any permission check; the `amq.default` mapping applies to the operations that *name* the default exchange (`basic.publish`, `queue.bind`, ...).

### Reserved Names

Exchange and queue names starting with `amq.` are reserved for pre-declared and standardized resources. A client may declare an `amq.*` name only with the **passive** flag (checking existence). A non-passive declaration is refused with **403 (access-refused)** whether or not the resource already exists, because the reserved-name check runs before the broker looks the resource up. Deleting the default exchange or an `amq.*` exchange is likewise refused with 403.

Server-generated queue names use the `amq.gen.` prefix and are exempt from this restriction.

## Auth File Format

The bootstrap auth file is JSON. Each user has
`vhost_permissions` with a permission triple per vhost. Replace every
`password_hash` placeholder below with a real hash before use: a RabbitMQ hash
(from `POST /api/auth/hash_password`, `rabbitmqctl hash_password`, or a RabbitMQ
definitions export), with `"hashing_algorithm"` set if it isn't SHA-256, or a
bcrypt hash. The placeholders cannot authenticate. The [systemd guide](../deployment/systemd/README.md#4-install-configuration-and-auth-file)
shows an interactive hash-generation command. Administrator tags grant management
capabilities. AMQP resource access still uses the permission triple.

The producer and consumer below cannot declare queues or exchanges. Provision
those resources with a separate account before connecting these clients.

```json
{
  "users": [
    {
      "username": "admin",
      "password_hash": "$2a$10$...",
      "vhost_permissions": [
        {
          "vhost": "/",
          "permission": {
            "configure": ".*",
            "write": ".*",
            "read": ".*"
          }
        }
      ],
      "tags": ["administrator"]
    },
    {
      "username": "producer",
      "password_hash": "$2a$10$...",
      "vhost_permissions": [
        {
          "vhost": "/",
          "permission": {
            "configure": "^$",
            "write": ".*",
            "read": "^$"
          }
        }
      ]
    },
    {
      "username": "consumer",
      "password_hash": "$2a$10$...",
      "vhost_permissions": [
        {
          "vhost": "/",
          "permission": {
            "configure": "^$",
            "write": "^$",
            "read": ".*"
          }
        }
      ]
    },
    {
      "username": "guest",
      "password_hash": "$2a$10$...",
      "vhost_permissions": [
        {
          "vhost": "/",
          "permission": {
            "configure": ".*",
            "write": ".*",
            "read": ".*"
          }
        }
      ],
      "tags": ["administrator"],
      "loopback_only": true
    }
  ]
}
```

### Loopback Restriction

Users with `"loopback_only": true` can only connect from the loopback interface; remote connections from such users are refused with **403 (access-refused)**. The file backend applies this only when the auth file sets the field (the `guest` entry in the example above does). The ANONYMOUS mechanism always creates its `guest` identity with this restriction, matching RabbitMQ's default loopback-only guest.

### Backward Compatibility

The old `permissions` field (resource/action/pattern) is automatically migrated to `vhost_permissions` on load. Each legacy action (`configure`/`write`/`read`) is mapped to the corresponding permission field using its pattern. Missing actions default to `^$` (deny all). A warning is logged during migration.

## Configuration

Enable authorization in the config file (canonical concatenated keys):

```yaml
security:
  authenticationenabled: true
  authenticationfilepath: /etc/amqp/auth.json
  authorizationenabled: true
  authmechanisms:
    - PLAIN
```

Snake_case spellings (`authentication_enabled`, `authorization_enabled`,
`auth_mechanisms`) are also accepted. Both bind to the same
fields. Unknown keys are reported at startup rather than silently ignored.

Environment variables apply with or without `--config`:

```bash
AMQP_SECURITY_AUTHENTICATION_ENABLED=true \
AMQP_SECURITY_AUTHORIZATION_ENABLED=true \
  amqp-server --config config.yaml
```

After import, use the [management auth endpoints](MANAGEMENT.md#users-and-permissions)
to change users and permissions in the Raft store. Deleting or disabling a user
disconnects their MQTT clients. MQTT topic ACL changes apply to subsequent
publishes and deliveries. In an embedded server using the file authenticator,
the application can reload the file for new connections. Existing AMQP sessions
in file-backed mode keep their authenticated user snapshot.

## Connection access control

Four lists restrict who may connect. Empty lists mean "no restriction".

```yaml
security:
  allowedhosts: ["10.0.0.0/8", "2001:db8::/32", "localhost"]
  blockedhosts: ["10.9.9.9"]
  allowedusers: ["app"]
  blockedusers: ["mallory"]
```

- **Host entries** are IP literals, CIDR prefixes, or the literal `localhost`
  (= `127.0.0.0/8` plus `::1/128`). Hostnames are rejected at startup:
  matching them would require reverse DNS on the accept path.
- **Precedence:** a blocked match wins; otherwise, when `allowedhosts` is
  non-empty, the peer must match it. `allowedhosts` has no implicit loopback
  exemption. Add `localhost` or `127.0.0.0/8` if local clients should connect.
- **IPv4-mapped IPv6** peers (`::ffff:10.0.0.5`) match IPv4 entries.
- **Host lists apply even when authentication is disabled.** They are network
  policy, not identity policy.
- **User lists apply only when authentication is enabled**, because without it
  every connection is the unverified `guest` identity. Usernames are matched
  exactly (case-sensitive). A refusal sends the same `Authentication failed`
  text as a wrong password, so it does not reveal whether the username exists.

### Failed-authentication limiting

After `security.authfailurelimit` failures in a window, further attempts from
that peer are refused before password verification:

```yaml
security:
  authfailurelimit: 5
  authfailurewindowms: 60000
```

The budget is per IPv4 address, and per IPv6 `/64` prefix (a single host
usually owns an entire /64, so per-address keys are easy to evade). Set
`authfailurelimit: 0` to disable. Behind a TCP proxy every client appears as
the proxy's address and shares one budget. Raise the limit or disable it in
that topology.

Refusals are counted in `amqp_auth_failures_total{reason}` with one of
`host_blocked`, `host_not_allowed`, `user_blocked`, `user_not_allowed`,
`rate_limited`, `bad_credentials`, or `unsupported_mechanism`.

## Error Handling

Authorization failures are **channel-level soft errors** (403 access-refused). The server sends `channel.close` with reply code 403. The connection stays open, so the client can open a new channel and continue.

Vhost access denial at `connection.open` is a **connection-level error** (402 invalid-path). The server sends `connection.close` and ends the connection.

## Virtual hosts

A vhost name is a permission key. The broker keeps one set of queues and
exchanges, so resources aren't separated by vhost. In standalone mode a client
may open any vhost its user has permissions for. The Raft journal and cluster
modes serve only the default vhost `/`. Opening any other vhost there fails with
402 (invalid-path).
