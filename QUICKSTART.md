# Quick Start

The examples below run a local broker with authentication off. Stop it with
Ctrl-C. Before you let remote clients in, set up [TLS](docs/TLS.md) and
[authentication and authorization](docs/AUTHORIZATION.md).

## Installation

### Pre-built binary

Download the archive and its `.sha256` file for your OS and architecture from
[the releases page](https://github.com/maxpert/strangeq/releases). Archives are
named `amqp-server-<version>-<os>-<arch>.tar.gz`, and macOS builds use `darwin`.
Set `archive` to the file you downloaded. This example is Linux on ARM64.

```bash
archive=amqp-server-0.16.0-linux-arm64.tar.gz
sha256sum -c "$archive.sha256" && tar -xzf "$archive" &&
  cd "${archive%.tar.gz}" && ./amqp-server --version
```

On macOS, use `shasum -a 256 -c` instead of `sha256sum -c`. Run the binary from
its directory as `./amqp-server`, or put it on your `PATH` to use the commands
below as written.

### From source

You need the Go version declared in [go.mod](src/amqp-go/go.mod) or later.

```bash
git clone https://github.com/maxpert/strangeq.git
cd strangeq/src/amqp-go
go build -o amqp-server ./cmd/amqp-server
sudo mv amqp-server /usr/local/bin/
```

Releases from v0.16.0 on include the unified Raft journal engine, clustering,
dynamic auth, and MQTT. Releases can lag behind the source, so build from source
to get changes that haven't shipped in a release yet.

## Start the server

```bash
# Defaults: data in ./data, listening on 127.0.0.1:5672, authentication off
amqp-server

# Write a full config file with every default, then start with it
amqp-server --generate-config config.yaml
amqp-server --config config.yaml

# TLS on the default port (5672). Create certificates first.
# docs/TLS.md covers a full setup on the standard TLS port, 5671.
amqp-server --tls --tls-cert cert.pem --tls-key key.pem

# Prometheus metrics and /health on 127.0.0.1:9419 (pprof stays off)
amqp-server --config config.yaml --enable-telemetry
```

Run `amqp-server -h` for every flag.

### Storage and durability

StrangeQ uses one unified Raft journal engine for both single-node and
multi-node deployments. A plain `amqp-server` start opens a single-node local
Raft instance (32 shards, 8 GiB journal quota) under `./data/cluster`. You can
promote that running node to a multi-node cluster via `SIGHUP` without AMQP downtime (see
[the clustering guide](docs/CLUSTERING.md)).

When moving from legacy standalone WAL storage, start with a fresh
`storage.path`. See [Upgrade requirements](docs/CLUSTERING.md#upgrades-and-cluster-administration)
for existing Raft journals and multi-node upgrades.

`storage.durability` sets what a publisher confirm survives:

- `barrier` (the default) survives a process kill and an OS crash.
- `flush` also survives power loss on macOS. On Linux it behaves like `barrier`,
  which already syncs to the drive.
- `process` survives a process kill while the OS keeps running. It's only
  allowed in single-node local mode (without `cluster.id`). Adding peers later
  switches that node to full durability for good.

```yaml
storage:
  path: ./data
  durability: process
```

### Environment variables

`AMQP_<SECTION>_<KEY>` variables apply with or without `--config`. Keys may use
underscores. Precedence is defaults, then the config file, then environment
variables, then flags you pass explicitly.

```bash
AMQP_NETWORK_ADDRESS=127.0.0.1:5673 AMQP_NETWORK_PORT=5673 amqp-server --config config.yaml
AMQP_NETWORK_ADDRESS=0.0.0.0:5672 amqp-server
AMQP_STORAGE_PATH=/var/lib/amqp amqp-server
AMQP_SERVER_LOGLEVEL=debug amqp-server
```

A generated config sets both `network.address` and `network.port`, so change both
to move the listener. The broker refuses to start when their ports disagree.

Binding `0.0.0.0` with authentication off lets anyone on the network publish,
consume and purge. The broker logs a warning at startup when you do this.
Turning on `security.authenticationenabled` also needs a readable auth file. See
[the auth file format](docs/AUTHORIZATION.md#auth-file-format).

## Test the connection

### Python

```bash
pip install pika
```

```python
import pika

connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()
channel.queue_declare(queue='hello', durable=True)
channel.basic_publish(exchange='', routing_key='hello', body='Hello World!')
print(" [x] Sent 'Hello World!'")
connection.close()
```

### Node.js

```bash
npm install amqplib
```

```javascript
const amqp = require('amqplib');

async function main() {
    const connection = await amqp.connect('amqp://localhost');
    const channel = await connection.createConfirmChannel();

    await channel.assertQueue('hello', { durable: true });
    channel.sendToQueue('hello', Buffer.from('Hello World!'));
    await channel.waitForConfirms();
    console.log(" [x] Sent 'Hello World!'");

    await connection.close();
}

main().catch(console.error);
```

### Go

In a new directory, create a module and add the client. Save the example as
`main.go` and run `go run .`.

```bash
go mod init example.com/strangeq-hello
go get github.com/rabbitmq/amqp091-go
```

```go
package main

import (
    "log"

    amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
    conn, err := amqp.Dial("amqp://guest:guest@localhost:5672/")
    if err != nil {
        log.Fatal(err)
    }
    defer conn.Close()

    ch, err := conn.Channel()
    if err != nil {
        log.Fatal(err)
    }
    defer ch.Close()

    q, err := ch.QueueDeclare("hello", true, false, false, false, nil)
    if err != nil {
        log.Fatal(err)
    }

    err = ch.Publish("", q.Name, false, false, amqp.Publishing{
        ContentType: "text/plain",
        Body:        []byte("Hello World!"),
    })
    if err != nil {
        log.Fatal(err)
    }

    log.Println(" [x] Sent 'Hello World!'")
}
```

[CLIENT_EXAMPLES.md](CLIENT_EXAMPLES.md) has consumers, exchanges and RPC.

## Configuration

[config.sample.yaml](src/amqp-go/config.sample.yaml) documents each key.
`amqp-server --generate-config` writes the full set, including the `cluster`
section. Relative paths such as `storage.path` resolve from the directory you
start the broker in, not from the config file's location.

```yaml
network:
  address: 127.0.0.1:5672

storage:
  path: ./data

server:
  loglevel: info
```

Keys you leave out keep their defaults, so a short file like this is valid.

## MQTT over WebSockets and HTTP/SSE

See the [MQTT support matrix](docs/MQTT.md#support-matrix) for protocol versions,
QoS, and persistent-session behavior.

Create an administrator in a [bootstrap auth file](docs/AUTHORIZATION.md#auth-file-format),
then enable MQTT and management for provisioning in `config.yaml`.

```yaml
security:
  authentication_enabled: true
  authentication_file_path: ./auth.json
management:
  enabled: true
mqtt:
  enabled: true
  address: "127.0.0.1:1883"
  ws_enabled: true
  ws_address: "127.0.0.1:8083"
```

Start the broker with this configuration and provision a device user using the
management listener. Replace `device-secret` with a password for this user.

```bash
curl -u admin -X PUT http://127.0.0.1:15672/api/strangeq/auth/users/device \
  -H 'Content-Type: application/json' \
  -d '{"password":"device-secret","topic_acls":[{"action":"all","permission":"allow","topic":"sensors/#"}]}'
```

WebSocket clients connect to `ws://127.0.0.1:8083/mqtt` or `/ws` and send their
credentials in the MQTT CONNECT packet. HTTP publish, retained inspection, and
Server-Sent Events use HTTP Basic or a Bearer API key.

```bash
# Subscribe to matching topics over SSE (run in a separate terminal)
curl -u device -N "http://127.0.0.1:8083/subscribe?filter=sensors/%2B/temp"

# Publish a retained message
curl -u device -X POST http://127.0.0.1:8083/publish \
  -H 'Content-Type: application/json' \
  -d '{"topic":"sensors/kitchen/temp","payload":"21.5","qos":1,"retain":true}'

# List retained messages (optional ?prefix=...)
curl -u device "http://127.0.0.1:8083/retained?prefix=sensors/"
```

### AMQP–MQTT bridge

Set `mqtt.bridge_enabled: true` on brokers that accept MQTT publishes for the
bridge. The broker creates two durable AMQP topic exchanges in `/`.

| Exchange | How to use it |
|---|---|
| `mqtt.ingress` | Publish over AMQP using a key such as `sensors.kitchen.temp`. Matching MQTT subscribers receive it as `sensors/kitchen/temp`. |
| `mqtt.egress` | Bind an AMQP queue using a key such as `sensors.*.temp` to receive MQTT publications from a bridge-enabled broker. |

AMQP publishers need write permission on `mqtt.ingress`. MQTT subscribers need
their usual topic ACLs. AMQP consumers need the permissions to bind and read
their egress queue. Ingress accepts optional `x-mqtt-qos` (an integer from 0 to 2)
and `x-mqtt-retain` (a boolean) headers. The defaults are QoS 0 and retain off.

The bridge maps MQTT `/` separators to AMQP `.` separators. MQTT topics with
literal dots or routing keys longer than 255 bytes stay on MQTT. Ingress traffic
flows only toward MQTT. Egress copies originate from MQTT publishers.

## Production deployment

Follow the [systemd guide](deployment/systemd/README.md) to create the service
account, install config and credentials, and start the service. Copying the unit
file alone isn't enough. The shipped systemd config turns on password
authentication and listens on all interfaces. Add TLS before you use it on a
network you don't trust.

## Troubleshooting

### Port already in use

```bash
sudo lsof -i :5672
AMQP_NETWORK_ADDRESS=127.0.0.1:5673 AMQP_NETWORK_PORT=5673 amqp-server --config config.yaml
```

### Connection refused

- Check that the broker is running and listening on the host and port the
  client uses. The default bind is loopback only.
- Read the terminal or service journal for startup errors. For more detail, set
  `server.loglevel: debug` and restart.
- Match the URL scheme to the listener: `amqp://` for plaintext, `amqps://` for
  TLS.
