# Dead-letter exchanges

A queue with `x-dead-letter-exchange` republishes messages it drops to that exchange.
Bind the dead-letter queues to the exchange as usual. Set `x-dead-letter-routing-key` to
replace the original routing key. Dead-lettered messages carry the RabbitMQ `x-death`
and `x-first-death-*` headers.

On a single node or in a cluster, the journal handles dead letters from
consumer rejects or nacks with `requeue=false`, message expiry, and messages
evicted to make room when a queue reaches its configured length limit.

## At-least-once dead-lettering

Set `x-dead-letter-strategy=at-least-once` to require a durable source
queue. StrangeQ stores the dead letter with the source settlement, then retries
pending deliveries to the destinations.

As in RabbitMQ, `x-dead-letter-strategy` is a quorum queue argument. Declare a
durable source queue with these arguments:

| Queue argument | Value |
| --- | --- |
| `x-queue-type` | `quorum` |
| `x-dead-letter-exchange` | The dead-letter exchange |
| `x-dead-letter-strategy` | `at-least-once` |
| `x-overflow` | `reject-publish` |

All four arguments are required, and the source queue must be durable. A declare
that's missing any of them is refused. A classic queue (no `x-queue-type`, or
`classic`) refuses `x-dead-letter-strategy` with `406 PRECONDITION_FAILED`. Declare the exchange and the durable destination
queues and bind them first, then the source. To skip the exchange, use the default exchange (`""`) and set
`x-dead-letter-routing-key` to the destination queue's name.

Pending dead letters wait for a route and retry destinations that are missing,
unbound, full or unavailable. Once the first route resolves, the dead letter
keeps that set of destination queues. A new leader resumes pending dead letters
after a restart or leader change. Cross-shard retries deduplicate copies within
the destination's deduplication window. A destination that is deleted and
declared again has a new queue identity.

Known limits:

- A dead letter with no matching route stays pending on the source and keeps its
  journal space. If the dead-letter exchange has nothing bound to it for long, pending
  dead letters can fill the journal quota. The broker then raises its journal alarm
  and new publishes wait for space. Bind the destinations before traffic starts.
- Follow the peer protocol and data-format requirements when upgrading.
  See [Upgrades](CLUSTERING.md#upgrades-and-cluster-administration).

See [Behavior and limits](CLUSTERING.md#behavior-and-limits) for the rest of the Raft
journal's feature set.
