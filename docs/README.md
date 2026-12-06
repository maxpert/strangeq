# StrangeQ documentation

Start with the [project README](../README.md) for what StrangeQ is and a quick start.

## Getting started

- [Quick start](../QUICKSTART.md): install a release or build from source, configure
  the broker, enable MQTT, WebSockets and HTTP, and deploy with systemd.
- [Client examples](../CLIENT_EXAMPLES.md): publishers, consumers, fanout, topic routing
  and RPC in Python, Node.js and Go.
- [RabbitMQ compatibility](RABBITMQ_COMPATIBILITY.md): what carries over from RabbitMQ,
  how its concepts map onto StrangeQ, and every known difference.

## Running StrangeQ

- [Clustering](CLUSTERING.md): start a cluster or grow one node into three, durability
  modes, journal space, failover and confirms, rolling upgrades, limits.
- [Management API and web UI](MANAGEMENT.md): enabling it, authentication, the REST API
  reference, cluster administration.
- [Metrics and health](METRICS.md): the telemetry listener, every Prometheus metric,
  and what to alert on.
- [Authorization](AUTHORIZATION.md): users, permission triples, the auth file and
  connection access control.
- [TLS](TLS.md): client TLS, mutual TLS and certificate setup.
- [systemd deployment](../deployment/systemd/README.md): service account, config and
  credentials for a production install.

## Protocols and features

- [MQTT](MQTT.md): the MQTT 3.1.1 and 5.0 support matrix, persistence and replay, HTTP
  publish, Server-Sent Events and the AMQP bridge.
- [Dead-letter exchanges](DEAD_LETTERING.md): at-most-once and at-least-once dead
  lettering.

## Performance

- [Benchmarks](BENCHMARKS.md): results against RabbitMQ 4.4, where each number comes
  from, the method, and how to rerun it.

## Project

- [Changelog](../CHANGELOG.md)
- [Contributing](../CONTRIBUTING.md)
- [Security policy](../SECURITY.md)
