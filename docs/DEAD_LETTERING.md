# Dead-letter exchanges

A queue with `x-dead-letter-exchange` republishes messages it drops to that exchange.
Bind the dead-letter queues to the exchange as usual. Set `x-dead-letter-routing-key` to
replace the original routing key. Dead-lettered messages carry the RabbitMQ `x-death`
and `x-first-death-*` headers.

What gets dead-lettered depends on the engine:

| Reason | Standalone engine | Raft journal (single node or cluster) |
|---|---|---|
| `basic.reject` or `basic.nack` with `requeue=false` | yes | yes |
| Message TTL expired | yes | no (TTL is refused) |
| Dropped by `x-max-length` / `x-max-length-bytes` | yes | no (length limits are refused) |
| Strategy | `at-most-once` (default) or `at-least-once` | `at-least-once` only |

## At-least-once dead-lettering

The default strategy, `at-most-once`, drops a dead letter if it can't be delivered. With
`at-least-once`, StrangeQ stores the dead letter before it settles the source message,
then keeps retrying until every destination has it.

Declare a durable source queue with these arguments:

| Queue argument | Value |
| --- | --- |
| `x-dead-letter-exchange` | The dead-letter exchange |
| `x-dead-letter-strategy` | `at-least-once` |
| `x-overflow` | `reject-publish` |

All three arguments are required, and the source queue must be durable. A declare
that's missing any of them is refused. Declare the exchange and the durable destination
queues and bind them first, then the source. To skip the exchange, use the default exchange (`""`) and set
`x-dead-letter-routing-key` to the destination queue's name.

Pending dead letters wait for a route and retry destinations that are missing, unbound,
full or unavailable. Once the first route resolves, the dead letter keeps that set of
destination queues. Pending dead letters take disk space until they're delivered.

A crash between storing a copy and recording that it was stored can deliver a duplicate.
That's the same at-least-once promise RabbitMQ quorum queues make.

### Standalone engine

`at-least-once` needs a durable source queue and `storage.durability` set to `barrier`
or `flush`. With `none` the declare is refused. Restart with the same data directory to
resume pending dead letters. Recovery can also replay a persistent source message, and
TTL expiry works from the head of the queue.

### Raft journal and clusters

Only `at-least-once` from a durable source queue is accepted. Dead-lettering is limited
to rejections and nacks without requeue, including `multiple=true` nacks. Dead letters
from messages published as transient are delivered too.

The source shard stores the dead letter when the reject commits. After a leader change
or restart, the new leader carries on with pending dead letters. A copy resent to a
queue on another shard is dropped if the destination already has it, so retries after a
failure don't duplicate. That protection lasts about 10 minutes per copy, and it doesn't
cover a destination queue that's deleted and declared again.

Known limits:

- A dead-letter source can't also set `x-max-length` or `x-max-length-bytes`, and TTL
  isn't available, so dead letters only come from rejections.
- A dead letter with no matching route stays pending on the source and keeps its
  journal space. If the dead-letter exchange has nothing bound to it for long, pending
  dead letters can fill the journal quota. The broker then raises its journal alarm
  and new publishes wait for space. Bind the destinations before traffic starts.
- Upgrade all brokers together. See [Upgrades](CLUSTERING.md#upgrades).

See [Behavior and limits](CLUSTERING.md#behavior-and-limits) for the rest of the Raft
journal's feature set.
