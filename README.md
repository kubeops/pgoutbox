# pgoutbox

![PgOutbox](wal-listener.png)

A service that helps implement the **Event-Driven architecture**.

To maintain the consistency of data in the system, we will use **transactional messaging** -
publishing events in a single transaction with a domain model change.

The service allows you to subscribe to changes in the PostgreSQL database using its logical decoding capability
and publish them to the NATS Streaming server.

## Logic of work
To receive events about data changes in our PostgreSQL DB
  we use the standard logic decoding module (**pgoutput**) This module converts
changes read from the WAL into a logical replication protocol.
  And we already consume all this information on our side.
Then we filter out only the events we need and publish them in the queue

### Event publishing

As the message broker will be used is of your choice:
- NATS JetStream [`type=nats`];
- Apache Kafka [`type=kafka`];
- RabbitMQ [`type=rabbitmq`].
- Google Pub/Sub [`type=google_pubsub`].

Service publishes the following structure.
The name of the topic for subscription to receive messages is formed from the prefix of the topic,
the name of the database and the name of the table `prefix + schema_table`.

```go
{
	ID        uuid.UUID       # unique ID
	Schema    string
	Table     string
	Action    string
	Data      map[string]any
	DataOld   map[string]any  # old data (see DB-settings note #1)
	EventTime time.Time       # commit time
}
```

Messages are published to the broker at least once!

### Filter configuration example

```yaml
databases:
  filter:
    tables:
      users:
        - insert
        - update

```
This filter means that we only process events occurring with the `users` table,
and in particular `insert` and `update` data. The same tables make up the publication
(see [DB setting](#db-setting)), so changes to any other table are not even sent.

A key `schema.table` (for example `tc.iam_role`) names a table in that schema; a
bare key names a table on the connection's search path. An event is matched by
its `schema.table` key first, then by its bare table name.

### Topic mapping
By default, output NATS topic name consist of prefix, DB schema, and DB table name,
but if you want to send all update in one topic you should be configured the topic map:
```yaml
topicsMap:
  main_users: "notifier"
  main_customers: "notifier"
```

## DB setting
You must make the following settings in the db configuration (postgresql.conf)
* wal_level >= “logical”
* max_replication_slots >= 1

The publication (_pgoutbox_) and the slot are created automatically when the service starts.
The publication covers only the tables in `listener.filter.tables`, so pgoutput drops the changes to every other
table inside PostgreSQL instead of sending them to the service just to be filtered out. That matters most for a
table that stores large values: it still writes WAL, which the server still decodes, but its rows are never sent.
Actions are still filtered by the service.

The publication is rebuilt from the filter on every start, dropped and recreated in one transaction, and a
publication left `FOR ALL TABLES` by an older version is replaced the same way. Changes made to it by hand are
overwritten at the next start. Logical decoding reads the publication as it was when each change was written, so:

* changes already waiting in the slot when the publication changes are still sent under the old definition;
* a table newly added to the filter is published from the start that adds it onwards.

https://www.postgresql.org/docs/current/sql-createpublication.html

Notes:

1. To receive `DataOld` field you need to change REPLICA IDENTITY to FULL as described here:
   [#SQL-ALTERTABLE-REPLICA-IDENTITY](https://www.postgresql.org/docs/current/sql-altertable.html#SQL-ALTERTABLE-REPLICA-IDENTITY)

### Connection poolers (pgpool-II, PgBouncer)

**Point `database.host` at the PostgreSQL primary, not at a pooler.** On
Kubernetes that means the primary Service, whose endpoints follow a promotion.

A logical replication stream cannot go through a protocol-aware pooler. pgpool-II
implements neither the `replication=database` startup option — it forwards the
startup packet to every backend, standbys included — nor the CopyBoth mode that
`START_REPLICATION` switches the connection into, so the stream stalls and the
pooler eventually tears the connection down. Slot and publication statements are
unsafe through a pooler too, because read/write splitting sends reads about
`pg_replication_slots` to standbys, where the slot state differs.

For deployments that are already aimed at pgpool, pgoutbox bypasses it rather
than failing in that confusing way: it runs `SHOW pool_nodes`, takes the backend
that PostgreSQL itself reports as the primary (`pg_role`, falling back to
pgpool's own `role`, which lags a failover), and dials that node for both the
queries and the replication stream. A plain PostgreSQL endpoint is detected and
used as is, so `database.host` accepts either.

Whichever way the address was obtained, the node is then asked
`pg_is_in_recovery()` before pgoutbox proceeds. A standby answers yes and the
connection is retried, because a plain host may point at a replica and pgpool
refreshes its view of the primary on a background poll, so it can name a backend
that has already been demoted.

### Failover

Resolution and verification happen on every connection attempt, nothing is
cached across restarts. When the primary changes:

* the connections to the old node break, ending the stream;
* if instead they stay open — a demoted node holding the socket, or a black holed
  network path — the `pg_is_in_recovery()` check in the connection loop notices
  within `refreshConnection` (15s by default);
* pgoutbox exits non-zero, and the restart resolves the new primary.

Resuming without a gap needs `listener.failover: true` together with PostgreSQL
17's `sync_replication_slots=on`, which keeps the slot in step on the standbys.
Otherwise the new primary has no slot, a fresh one is created at the current LSN,
and changes committed before the promotion but not yet published are lost.

## Service configuration
```yaml
listener:
  slotName: myslot_1
  refreshConnection: 15s
  heartbeatInterval: 10s
  filter:
    tables:
      seasons:
        - insert
        - update
  topicsMap:
    schema_table_name: "notifier"
logger:
  level: info
  fmt: json
database:
  host: localhost # the PostgreSQL primary, or a pgpool endpoint to discover it through
  port: 5432
  name: my_db
  user: postgres
  password: postgres
  debug: false
publisher:
   type: nats
   address: localhost:4222
   topic: "wal_listener"
   topicPrefix: ""
monitoring:
  sentryDSN: "dsn string"
  promAddr: ":2112"
```
We are using [Viper;](https://github.com/spf13/viper) it means you can override each value via env variables with `WAL_` prefix.

_for instance: `WAL_DATABASE_PORT=5433`_

## Monitoring

### Sentry
If you specify an DSN-string for the [Sentry](https://sentry.io/) project, the next level errors will be posted there via a hook:
* Panic
* Fatal
* Error

### Prometheus
You can take metrics by specifying an endpoint for Prometheus in the configuration.
#### Available metrics

| name                        | description                          | fields             |
|-----------------------------|--------------------------------------|--------------------|
| published_events_total      | the total number of published events | `subject`, `table` |
| filter_skipped_events_total | the total number of skipped events   | `table`            |

### Kubernetes
Application initializes a web server (*if a port is specified in the configuration*) with two endpoints 
for readiness `/ready`  and liveness `/healthz` probes.

## Docker

You can start the container from the project folder (configuration file is required).

See `./config_example.yml` for an example configuration.
Be sure to copy the file to the docker image in the `Dockerfile` prior to running [after the build setp](https://kubeops.dev/pgoutbox/blob/master/Dockerfile#L31)
ex:
```docker
COPY /config.yml .
```

Сontainer preparation is carried out with the help of a multi-stage build, which creates after itself auxiliary images of a large size.
Please don't forget to delete them:
```shell
docker image prune --filter label=stage=builder
```
