<div align="center">
  
# 📤 Spring Boot Transactional Outbox

### The order is committed, so the event goes out. Delivered twice, handled once.

[![CI](https://github.com/dmitriy-iliyov/spring-transactional-outbox/actions/workflows/ci.yml/badge.svg)](https://github.com/dmitriy-iliyov/spring-transactional-outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/dmitriy-iliyov/spring-transactional-outbox/graph/badge.svg)](https://codecov.io/gh/dmitriy-iliyov/spring-transactional-outbox)
[![Java](https://img.shields.io/badge/Java-21-orange?logo=openjdk)](https://openjdk.org/)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.5-brightgreen?logo=springboot)](https://spring.io/projects/spring-boot)
[![Kafka](https://img.shields.io/badge/Kafka-at--least--once-black?logo=apachekafka)](https://kafka.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-outbox%20%26%20inbox-336791?logo=postgresql)](https://www.postgresql.org/)
[![Built on oncebox](https://img.shields.io/badge/built%20on-oncebox%202.0.0-6f42c1)](https://github.com/dmitriy-iliyov/oncebox)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)

</div>

A customer places an order. The order service stores it and tells the rest of the system through Kafka. Then
Kafka is down for a minute - or the service crashes right after the commit - and the event is gone: the order
exists, and nobody downstream has ever heard of it. Or the other way round: the event is sent, the transaction rolls
back, and the customer is notified about an order that was never stored.

This repository is a pair of Spring Boot services where neither can happen. The order service writes every event
into a **transactional outbox** in the same transaction as the order, and a poller delivers it to Kafka afterwards,
retrying until it gets through. On the other side, the notification service records every consumed event id in a
**transactional inbox**, so the redeliveries that at-least-once delivery brings with it are recognised and skipped.

> **Built on [oncebox](https://github.com/dmitriy-iliyov/oncebox) `2.0.0`**
> for Spring Boot: polling publication to Kafka or RabbitMQ with per-type retries, backoff, stuck recovery and a DLQ,
> and idempotent consumption through an inbox. The outbox in `order-service` and the inbox in `notification-service`
> both run on the `oncebox-starter`.

## 📑 Contents

- [Highlights](#-highlights)
- [Why an outbox?](#-why-an-outbox)
- [Architecture](#%EF%B8%8F-architecture)
- [How it works](#-how-it-works)
- [Delivery guarantees](#%EF%B8%8F-delivery-guarantees)
- [When an event cannot be delivered](#-when-an-event-cannot-be-delivered)
- [Keeping the tables small](#-keeping-the-tables-small)
- [Quick start](#-quick-start)
- [See the inbox at work](#-see-the-inbox-at-work)
- [Observability](#-observability)
- [Load testing](#-load-testing)
- [Troubleshooting](#-troubleshooting)
- [Tests](#-tests)
- [Modules](#-modules)

## ✨ Highlights

- **Atomic publishing.** The order and its event are one transaction: if the order is committed, the event will be
  delivered; if it rolls back, there is no event.
- **Two ways to publish.** `order-created` is published with an explicit `OutboxPublisher.publish(...)` call,
  `order-cancelled` declaratively with `@OutboxPublish` on the transactional method.
- **Tuned per event type.** Each type has its own poller, batch size, polling mode, retry count and backoff: order
  creation is polled adaptively from 100 ms, cancellations on a fixed 1 s schedule.
- **Kafka outages are waited out.** Events stay in the table while the broker is away and are retried with backoff;
  producer timeouts are kept below oncebox's emergency and stuck thresholds, so a send is never reported failed and
  then delivered anyway.
- **Duplicates are a no-op.** The same event id delivered three times produces one notification - no error, no
  retry, no dead letter, just a skip.
- **Effectively-once side effects.** The inbox record and the notification commit in one transaction; if the
  notification fails, both roll back and the redelivery runs it again.
- **Nothing silently dropped.** An outbox event that exhausts its retries moves to a DLQ table with a REST API to
  inspect and retry it; a consumed record that keeps failing lands on `order-events-dlt` instead of being committed
  past.
- **Standard errors and docs.** Every error is an [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457) problem
  detail; the order API is described with OpenAPI.

## 🤔 Why an outbox?

Storing an order and sending its event to Kafka are **two writes to two systems**, and no transaction spans both. Send
before the commit, and a rollback leaves an event about an order that does not exist. Send after the commit, and a
crash, a restart or a broker outage in between loses the event for good. Neither is rare: deployments restart services
every day, and brokers have maintenance windows.

The outbox turns the second write into a row in the same database, inside the same transaction as the order. The
database guarantees the two commit together; delivering the row to Kafka becomes a separate, retryable job.

| Approach | ✅ Pros | ⚠️ Cons |
|----------|---------|---------|
| **Send to Kafka in the request** | ✅ Nothing to build<br>✅ Lowest latency | ❌ A crash or an outage between commit and send loses the event<br>❌ Sending first announces orders that may roll back |
| **In-memory queue after commit** | ✅ Low latency<br>✅ No extra polling | ❌ The queue dies with the process: a restart loses what was not sent yet<br>❌ Needs a recovery job on top anyway |
| **Log-based CDC (Debezium)** | ✅ Near real-time, no polling load<br>✅ No change to the write path | ❌ Kafka Connect, replication slots and WAL settings to run and monitor<br>❌ Tied to one database's log format |
| **Polling outbox** *(this project)* | ✅ Event and change commit together, on any database<br>✅ Retries, backoff, DLQ and stuck recovery in plain SQL<br>✅ Nothing to run besides the service itself | ⚠️ Latency of one polling interval<br>⚠️ The outbox table needs scheduled clean-up (built in) |

Polling is the choice when portability and explicit control matter more than the last milliseconds of latency, and
adaptive polling keeps that interval short while there is work to do.

An outbox delivers **at least once**: an event whose acknowledgement was lost is sent again, and Kafka itself
redelivers after a consumer crash or a rebalance. That is why the consumer has an **inbox**. Instead of every handler
inventing its own check ("has this effect already happened?"), the inbox asks one question for every consumer - "have
I seen this event id?" - and answers it from one table, in the same transaction as the effect.

## 🏗️ Architecture

![Architecture: order-service, Kafka and notification-service](docs/images/architecture.png)

| Service | Listens to | Does | oncebox |
|---------|------------|------|---------|
| `order-service` | HTTP | stores and cancels orders, publishes `order-created` / `order-cancelled` | transactional outbox + DLQ API |
| `notification-service` | `order-created`, `order-cancelled` | notifies the customer and stores the notification | `@TransactionalConsumer` inbox |

The [architecture guide](docs/architecture.md) follows a request and an event through each service: the
transaction boundaries, the outbox event lifecycle, the data model, health and configuration.

## 🔄 How it works

### Publishing - `order-service`

![Publishing through the transactional outbox](docs/images/sequence-publishing.png)

If the transaction rolls back, there is no event. If Kafka is down, the event waits in the table and is retried with
backoff: `order-created` up to 5 times starting at 2 s and doubling, `order-cancelled` up to 3 times starting at 5 s
and tripling. The poller locks its batch with `FOR UPDATE SKIP LOCKED`, so several instances of `order-service` can
run side by side without sending the same row twice.

A batch that a crashed instance left half-sent is picked up by **stuck recovery**: events locked for longer than
10 minutes are returned to the queue. The Kafka producer is configured so that this never races a send still in
flight - a send blocks for metadata at most 2 s and either completes or fails within oncebox's 90 s emergency
timeout, both well inside the stuck threshold.

The event id travels as the `oncebox_event_id` header, next to `oncebox_event_type`; it is the id the consumer
deduplicates on. Everything else a consumer needs to correlate - the correlation id of the request (`X-Correlation-Id`,
generated when absent), the moment of the change and the W3C trace parent - is part of the payload.

### Effectively-once - `notification-service`

![Effectively-once consumption in notification-service](docs/images/sequence-effectively-once.png)

The event id and the notification are **one transaction**. If anything fails - a constraint, a lost connection - both
roll back, the error handler retries the record, and the retry runs as if it were the first time. This is what
*effectively-once* means: the handler may run more than once, but only one run ever commits, so each event produces
exactly one notification.

The payload class is resolved from the `oncebox_event_type` header through the inbox mappings, so one listener reads
both event types off one topic into the sealed `OrderEvent` contract.

## 🛡️ Delivery guarantees

| Hop | Guarantee | How |
|-----|-----------|-----|
| order change → outbox | **atomic** | one database transaction |
| outbox → Kafka | **at-least-once** | polling, `acks=all`, idempotent producer, retries with backoff, stuck recovery |
| Kafka → `notification-service` | **effectively-once** | inbox id and notification in one transaction, manual offset commit |
| an outbox event that fails every retry | **parked** | `outbox_dlq_events`, REST API to inspect and retry |
| a consumed record that fails every retry | **parked** | `order-events-dlt` |

No ordering is guaranteed on any hop: events of one order can arrive in either order, and each notification is stored
on its own.

## 🚦 When an event cannot be delivered

**On the producer side**, an event that exhausts its retries is marked `FAILED` and moved from `outbox_events` to `outbox_dlq_events` with
status `MOVED`, so it no longer blocks the ones behind it. The DLQ is managed over REST under
`/api/outbox-dlq/events`:

```bash
curl http://localhost:8080/api/outbox-dlq/events/count?status=MOVED

# send one event back to the outbox for another round of retries
curl -X PATCH http://localhost:8080/api/outbox-dlq/events/{id} \
  -H "Content-Type: application/json" \
  -d '{"status": "TO_RETRY"}'
```

Batch reads, updates and deletes are available under `/batch`; `RESOLVED` closes an event without sending it.

**On the consumer side**, failures are told apart by what retrying could change:

- a **transient** failure - the database restarting, no connection to be had - is retried with a pause growing from
  1 s to 30 s for as long as it lasts, holding the partition: an outage delays notifications, it does not send healthy
  events to the dead letter topic;
- a failure that **repeats the same way** is retried 3 times, 1 s apart, and the record is then published to
  `order-events-dlt` before its offset is committed;
- a record that **can never succeed** - a payload that does not convert, an event type missing from the inbox
  mappings, a missing or malformed event id - goes to `order-events-dlt` at once, without retries.

## 🧹 Keeping the tables small

Every table that grows with traffic is cleaned on a schedule by oncebox, under a distributed lock, so only one
instance of a service cleans at a time:

| Table | Service | Kept for |
|-------|---------|----------|
| `outbox_events` (processed) | `order-service` | 24 h |
| `outbox_dlq_events` (resolved) | `order-service` | 7 days |
| `inbox_events` | `notification-service` | 7 days |

The inbox TTL is not arbitrary. An inbox recognises an event only while it still remembers its id, so the TTL has to
outlive every way the event can come back - a redelivery after a crash, a rebalance, or a consumer group rewound over
the topic's retention. If you keep `order-events` longer or replay further back, raise the inbox TTL with it.

## 🚀 Quick start

All you need is **Docker**. [`docker/compose.servlet.yml`](docker/compose.servlet.yml) runs both services with a
database each and a Kafka of their own:

```bash
git clone https://github.com/dmitriy-iliyov/spring-transactional-outbox.git
cd spring-transactional-outbox
docker compose -f docker/compose.servlet.yml up -d --wait
```

The services run from the images published to GHCR; one that cannot be pulled is built from the sources, which
takes a few minutes the first time, and `--build` rebuilds them from your checkout. `--wait` returns once both
services report ready. Each
[GitHub release](https://github.com/dmitriy-iliyov/spring-transactional-outbox/releases) also carries the compose
files of that version as an archive, so the stack runs without cloning the repository.

| | URL |
|---|---|
| order-service | http://localhost:8180 |
| order-service Swagger UI | http://localhost:8180/swagger-ui.html |
| notification-service | http://localhost:8181 |

**1. Place an order:**

```bash
curl -i -X POST http://localhost:8180/api/v1/orders \
  -H "Content-Type: application/json" \
  -H "X-Correlation-Id: checkout-1" \
  -d '{
    "customerId": 1001,
    "items": [
      {"productId": "sku-1", "quantity": 2, "price": 10.50},
      {"productId": "sku-2", "quantity": 1, "price": 5.25}
    ]
  }'
# HTTP/1.1 201
# Location: http://localhost:8180/api/v1/orders/1
# X-Correlation-Id: checkout-1
# {"id":1,"customerId":1001,"status":"CREATED","total":26.25,"createdAt":"...","cancelledAt":null,"items":[...]}
```

Every response echoes `X-Correlation-Id` (or returns a generated UUID when omitted), matching the service logs.
An order takes up to 50 items, each with a whole quantity of at most 1000 and a price with at most 12 integer and 2
fraction digits; anything else is answered with `400` and the offending field named.

**2. Watch it arrive** - within a few seconds the notification service has stored one notification for it:

```bash
curl "http://localhost:8181/api/v1/notifications?orderId=1"
# [{"id":1,"eventId":"...","orderId":1,"customerId":1001,"type":"ORDER_CREATED","channel":"LOG","createdAt":"..."}]
```

**3. Cancel it:**

```bash
curl -X POST http://localhost:8180/api/v1/orders/1/cancel
# {"id":1,"customerId":1001,"status":"CANCELLED",...,"cancelledAt":"..."}

curl "http://localhost:8181/api/v1/notifications?orderId=1"
# [..."type":"ORDER_CREATED"..., ..."type":"ORDER_CANCELLED"...]
```

Cancelling it a second time is answered with `409 Conflict`, and only one `order-cancelled` event is published.

Errors come back as RFC 9457 problem details, with a `type` a client can branch on:

```json
{
  "type": "https://spring-transactional-outbox/errors/order-not-found",
  "title": "Order not found",
  "status": 404,
  "detail": "Order 999 not found",
  "instance": "/api/v1/orders/999",
  "path": "/api/v1/orders/999",
  "timestamp": "2026-11-14T10:00:00Z"
}
```

**4. Stop it** when you are done - after [seeing the inbox at work](#-see-the-inbox-at-work), say. `down` removes
the containers, `-v` their data as well:

```bash
docker compose -f docker/compose.servlet.yml down -v
```

### 🛠️ Run from source

To run the services from your IDE or with Maven, you need **Java 21** and **Maven 3.9+** besides Docker. The
[`docker-compose.yml`](docker-compose.yml) in the repository root starts only the infrastructure:

```bash
docker compose up -d
```

| Container | Host port |
|---|---|
| `orders-db` (PostgreSQL, database / user / password `orders`) | 5432 |
| `notifications-db` (PostgreSQL, database / user / password `notifications`) | 5433 |
| `kafka` | 9092 |

A one-off `kafka-init` container creates the topics, `order-events` with 3 partitions and its dead letter topic
`order-events-dlt`, and exits; Kafka does not create topics on its own. The image versions and host ports are set
in [`.env`](.env).

Then build and start the services, one terminal each. `install` puts the shared event contract module into your
local Maven repository, so each service can then be started on its own; the `local` profile logs plain text
instead of the JSON lines meant for a log shipper. The application tables come from Liquibase, the outbox and inbox
tables are created by oncebox on startup:

```bash
mvn clean install -DskipTests

mvn -pl order-service spring-boot:run -Dspring-boot.run.profiles=local
DB_PORT=5433 mvn -pl notification-service spring-boot:run -Dspring-boot.run.profiles=local
```

The services now answer on http://localhost:8080 and http://localhost:8081; the requests above work the same on
these ports. `docker compose down -v` stops the infrastructure and removes its data.

## 🔁 See the inbox at work

Send the last `order-created` event to Kafka **once more, under its original id** - exactly what a lost
acknowledgement or a consumer restart would do. Processed events stay in `outbox_events` until the clean-up, so the id and
payload are still there:

```bash
# with the admin redelivery switch on (ADMIN_REDELIVERY_ENABLED=true), resend a stored outbox event by its id
curl -X POST http://localhost:8180/api/v1/admin/outbox-events/<event-id>/redeliver
```

Or reproduce it manually against Kafka:

```bash
EVENT=$(docker compose -f docker/compose.servlet.yml exec -T orders-db psql -U orders -d orders -Atc \
  "SELECT id || ' ' || payload FROM outbox_events
   WHERE event_type = 'order-created' ORDER BY created_at DESC LIMIT 1")

printf 'oncebox_event_id:%s,oncebox_event_type:order-created\t%s\n' "${EVENT%% *}" "${EVENT#* }" \
  | docker compose -f docker/compose.servlet.yml exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
      --bootstrap-server kafka:29092 --topic order-events --property parse.headers=true
```

The console producer sends the payload with the same headers the outbox sets. The notification service receives it,
finds the id in `inbox_events`, and skips it:

```bash
curl "http://localhost:8181/api/v1/notifications?orderId=1"   # still one ORDER_CREATED notification
```

With the services run from source, leave out `-f docker/compose.servlet.yml` and ask the notification service on
8081. Send the same payload under a **new** id, and it is a new event - a second notification is stored. The inbox
deduplicates deliveries of one event, not events that happen to look alike.

## 🔭 Observability

Both compose files take `--profile observability`, which adds the monitoring of
[`monitoring/compose.yml`](monitoring/compose.yml): with the servlet stack it watches the services and databases in
it, with the root file the services started on the host and their databases, on host ports of its own so both can
run at once.

```bash
TRACING_EXPORT_ENABLED=true docker compose -f docker/compose.servlet.yml --profile observability up -d --wait
docker compose --profile observability up -d     # for the services run from source
```

| | Servlet stack | Services on the host |
|---|---|---|
| Grafana (`admin` / `admin`) | http://localhost:3100 | http://localhost:3000 |
| Prometheus | http://localhost:9190 | http://localhost:9090 |
| Tempo, OTLP over HTTP | http://localhost:4418 | http://localhost:4318 |
| OpenSearch, on this machine only | http://localhost:9210 | http://localhost:9200 |
| OpenSearch Dashboards, on this machine only | http://localhost:5701 | http://localhost:5601 |

Stop it with the same profile, or its containers are left running:
`docker compose -f docker/compose.servlet.yml --profile observability down` for the servlet stack and
`docker compose --profile observability down` for the root file, with `-v` to drop the collected data.

### 📊 Metrics and dashboards

Both services expose `/actuator/prometheus`: the outbox and inbox metrics of oncebox, the order creations turned
away by the rate limits and the bulkhead, and the usual HTTP, connection pool, Kafka client and JVM metrics, all
tagged with the `application`. Grafana comes with its dashboards provisioned from
[`monitoring/grafana/dashboards`](monitoring/grafana/dashboards):

- **Outbox** - the events waiting in the table, the rate they reach Kafka, the pollers and the dead letter queue;
- **Inbox** - the events handled for the first time, the duplicates skipped, failed handling, the dead letter
  topic and the consumer lag;
- **Orders and notifications** - orders placed and cancelled, requests turned away, the HTTP API, the connection
  pools and the JVM of both services;
- **PostgreSQL** - connections, transactions, cache and locks of both databases, and the size, dead rows and
  vacuum state of their tables, the outbox and inbox tables among them;
- **Traces** - the latency of the order API with exemplars that open the trace of a request, and the recent and
  failed traces of both services.

#### Reading the inbox

The `inbox_events_total` counter has four `type` values:

| Type | What it counts | What a rise means |
|---|---|---|
| `consumed` | Event ids recorded in the inbox for the first time. This includes attempts whose handling is later rolled back. | More events are reaching the inbox for their first processing attempt; it does not necessarily mean their handling succeeded. |
| `rejected_duplicates` | Redelivered events whose ids are already recorded in the inbox. | The inbox is skipping duplicate handling as intended. This is expected, for example, after a consumer rebalance or a producer retry. |
| `failed` | Attempts to handle an event that threw an exception. Each retry counts again. | The handler is failing. The transaction rolls back, including the inbox id, so the event can be retried. If retries are exhausted, it is sent to the dead letter topic. |
| `cleaned` | Inbox ids removed after they exceed the cleanup TTL. | The cleanup job is removing expired inbox records; this is normal maintenance, not failed notification handling. |

The first row of the **Inbox** dashboard gives a quick operational overview. **Consumed / s** shows the rate of first-time inbox registrations, while **Duplicates skipped** and **Failed handling** count their respective events or attempts over the last hour. **Sent to the dead letter topic** is intended to show successful dead-letter publishes over the last hour, and **Consumer lag** shows how many records on assigned partitions are still waiting to be consumed.

Every metric and what each panel answers are in the [observability guide](docs/observability.md).

### 🔍 Structured logging

Outside the `local` profile every log line is a JSON object with the `traceId` and `spanId` of the work in progress
and, in the order service, the `correlationId`, `orderId` and `customerId` of the request. With the `json-file`
profile a service writes its lines to a file as well, which Fluent Bit tails and ships to OpenSearch, one
`service-logs-<date>` index a day, each deleted after a week. The servlet stack runs its services with the profile
and their files in a volume; a service started on the host joins with the profile and the `logs` directory of the
repository:

```bash
APP_LOGGING_JSON_FILE_DIR=$PWD/logs \
  mvn -pl order-service spring-boot:run -Dspring-boot.run.profiles=local,json-file
```

OpenSearch Dashboards opens on the `service-logs-*` index pattern, with saved searches in Discover: **Orders
created**, **Orders cancelled**, **Order across both services** (every line naming an order, narrowed with
`orderId:<id>`) and **Order service errors**. The fields and the shipping are described in the
[logging guide](docs/logging.md).

### 🔗 Distributed tracing

Traces go to Grafana Tempo. In the servlet stack `TRACING_EXPORT_ENABLED=true` switches their export on; it is
off by default, so a stack started without the profile does not keep failing to reach a Tempo that is not there.
A service started on the host exports them once pointed at the Tempo of the root file, the notification service
with `DB_PORT=5433` as before:

```bash
MANAGEMENT_OTLP_TRACING_ENDPOINT=http://localhost:4318/v1/traces \
  mvn -pl order-service spring-boot:run -Dspring-boot.run.profiles=local
```

An event is sent by a poller after the request has ended, so it cannot carry the request's span on. The order
service writes the request's W3C `traceparent` into the event instead, and the notification service handles the
event in a span that links back to it: in Tempo, the handling of a notification leads to the request that placed
the order.

## ⚡ Load testing

[Gatling](https://gatling.io/) simulations in [`tests/load-tests`](tests/load-tests/README.md) create orders
against a running stack and fail the run when more than 1% of the requests fail or the 95th percentile is above
500 ms. A load test sends everything from one address, so the stack is started with the rate limits raised:

```bash
ORDER_RATE_LIMIT_GLOBAL_CAPACITY=1000 ORDER_RATE_LIMIT_PER_IP_CAPACITY=1000 \
  docker compose -f docker/compose.servlet.yml --profile observability up -d --wait

./mvnw -pl tests/load-tests gatling:test -DbaseUrl=http://localhost:8180 -Dprofile=steady
```

| Profile | Load | Answers |
|---|---|---|
| `smoke` (default) | 5 requests a second for 30 s | does the service answer under a light load; CI runs it on every pull request |
| `steady` | a ramp to 50 requests a second, held for 5 min | the latency of a sustained load |
| `peak` | 10 to 50 requests a second in 5 steps of 10, a minute each | the rate at which the latency starts to climb |

Rates and durations are system properties (`-Drps=200 -DdurationSeconds=600`). The HTML report is written to
`tests/load-tests/target/gatling/`. While a run is going, the **Outbox** dashboard shows whether publishing keeps
up with the writes - the pending events should stay flat - and **Orders and notifications** shows the API latency
and the connection pools.

## 🩺 Troubleshooting

What goes wrong when the stacks are run, by what you see. Problems of building and testing are covered in
[CONTRIBUTING.md](CONTRIBUTING.md#troubleshooting). The commands below are written for the servlet stack; for the
root file, drop `-f docker/compose.servlet.yml`. Pass `--profile observability` to `ps` and `logs` as well when the
stack was started with it.

### `port is already allocated`

```text
Bind for 0.0.0.0:8180 failed: port is already allocated            # another container holds the port
failed to bind host port 0.0.0.0:8180/tcp: address already in use  # a process on the host holds it
```

Something else holds the host port named in the message. `docker ps --filter publish=8180` finds a container
on it, `lsof -i :8180` (macOS, Linux) or `netstat -ano | findstr :8180` (Windows) a process. Stop it, or move the
port of the stack: a variable set in the shell wins over the default.

| Host ports | Stack | Variables | Defaults in |
|---|---|---|---|
| 8180, 8181 | servlet | `ORDER_SERVICE_PORT`, `NOTIFICATION_SERVICE_PORT` | [`docker/compose.servlet.yml`](docker/compose.servlet.yml) |
| 3100, 9190, 4418, 9210, 5701 | servlet, observability | `GRAFANA_PORT`, `PROMETHEUS_PORT`, `TEMPO_OTLP_PORT`, `OPENSEARCH_PORT`, `OPENSEARCH_DASHBOARDS_PORT` | [`monitoring/servlet.env`](monitoring/servlet.env) |
| 5432, 5433, 9092 | root | `ORDERS_DB_PORT`, `NOTIFICATIONS_DB_PORT`, `KAFKA_PORT` | [`.env`](.env) |
| 3000, 9090, 4318, 9200, 5601 | root, observability | the same names as for the servlet stack | [`monitoring/host.env`](monitoring/host.env) |

```bash
ORDER_SERVICE_PORT=18180 GRAFANA_PORT=13100 \
  docker compose -f docker/compose.servlet.yml --profile observability up -d --wait
```

The URLs above then use the new ports, and so does `-DbaseUrl` of a load test. The services run from source expect
the default ports of the root file, so moving one means telling them: `DB_PORT=<ORDERS_DB_PORT>` for the order
service, `DB_PORT=<NOTIFICATIONS_DB_PORT>` for the notification service and
`KAFKA_BOOTSTRAP_SERVERS=localhost:<KAFKA_PORT>` for both.

### `--wait` fails or times out

```text
container outbox-servlet-order-service-1 is unhealthy
application not healthy after 300s
```

`--wait` gives up when a container reports unhealthy or exits, or, with `--wait-timeout`, when the time runs out.
The message does not always name the container at fault, so list them all, the finished one-off ones included,
and read the logs of the one that is not `healthy`, `running` or `Exited (0)`:

```bash
docker compose -f docker/compose.servlet.yml ps -a
docker compose -f docker/compose.servlet.yml logs --tail 100 order-service
```

A service waits for its database and for `kafka-init`, so a broken `kafka` or `orders-db` shows up as a service
that never starts; `Restarting` means the service itself fails on startup. A service is given about two minutes to
become ready. On a slow machine, where the image is built from source the first time, allow more, then wait again
once everything is built:

```bash
docker compose -f docker/compose.servlet.yml up -d --wait --wait-timeout 600
```

### Changes not visible in the containers

Compose starts an image already on the machine as it is: the
`ghcr.io/dmitriy-iliyov/spring-transactional-outbox/*:latest` images pulled or built the first time stay until
they are replaced, so neither a new release nor a change in your checkout reaches the containers.
`docker image ls ghcr.io/dmitriy-iliyov/spring-transactional-outbox/*` shows when yours were created.

```bash
# your checkout
docker compose -f docker/compose.servlet.yml up -d --build --wait

# the latest release
docker compose -f docker/compose.servlet.yml pull order-service notification-service
docker compose -f docker/compose.servlet.yml up -d --wait
```

An image built with `--build` carries the same `latest` tag as the released one, so it keeps running until the
next `pull`. `APP_VERSION=0.1.0` runs a release of your choice instead of `latest`.

### No logs in OpenSearch Dashboards

Discover shows no results, or `service-logs-*` has no data. OpenSearch watches the disk its data is on: from 85%
full it puts no new shards on it, so the `service-logs-<date>` index of the day cannot be created, and from 95% it
makes its indices read-only. That disk is the Docker disk - the virtual disk of Docker Desktop, or the file system
of `/var/lib/docker` on Linux - not necessarily the disk your files are on.

```bash
docker system df                                                    # what Docker takes
docker compose -f docker/compose.servlet.yml --profile observability logs opensearch | grep -i watermark
curl -s "http://localhost:9210/_cat/allocation?v"                    # disk.percent of OpenSearch
curl -s "http://localhost:9210/_cat/indices/service-logs-*?v"        # red, or missing, when it is full
```

The log shows a line such as `high disk watermark [90%] exceeded on [...]`. Free space: `docker image prune` and
`docker builder prune` remove unused images and build cache; `docker volume prune` also removes the data of the
stacks that are not running. Docker Desktop can be given a larger disk under *Settings → Resources*. Once there is
room, OpenSearch accepts writes again, and Fluent Bit, which retries without limit, delivers the lines it holds.
Use port 9200 instead of 9210 for the root file.

## 🧪 Tests

`mvn clean verify` runs every test against real PostgreSQL and Kafka in Testcontainers (Docker required) and keeps
each module at **80%+ line coverage** with JaCoCo. The end-to-end tests start each service from its built jar and play
the other side through Kafka directly:

- ✅ a valid order - stored, `order-created` published exactly once
- ✅ an invalid order - `400`, nothing published
- ✅ a cancellation - `order-cancelled` published with the request's correlation id; a second one - `409`, still one
  event; an unknown order - `404`, nothing published
- ✅ Kafka paused while an event is being sent - the send fails, is retried after Kafka is back, and is delivered once
- ✅ the same event delivered three times - one notification
- ✅ the same payload under two event ids - two notifications
- ✅ a notification whose insert fails once - the inbox record rolls back with it, the retry notifies once
- ✅ the database away when an event arrives - the event waits and is notified once the database is back
- ✅ an unknown event type or a missing event id - moved to the dead letter topic at once, without retries, and the
  events after it are still consumed

See [CONTRIBUTING.md](CONTRIBUTING.md) for the test conventions.

## 📦 Modules

| Module | Purpose |
|--------|---------|
| [`events-contract`](events-contract/README.md) | event types and the sealed `OrderEvent` payload records shared by both services |
| `order-service` | orders API, transactional outbox, outbox DLQ API |
| `tests/order-service-e2e-tests` | end-to-end tests of `order-service`, including a Kafka outage |
| `notification-service` | transactional inbox, notifications and their API, dead letter topic |
| `tests/notification-service-e2e-tests` | end-to-end tests of `notification-service`: redelivery, failures, dead letters |
| [`tests/load-tests`](tests/load-tests/README.md) | Gatling simulations of order creation against a running stack |

## 🤝 Contributing

Contributions are welcome - from a version bump to a new consumer. Issues labelled
[`good first issue`](https://github.com/dmitriy-iliyov/spring-transactional-outbox/issues?q=is%3Aissue+is%3Aopen+label%3A%22good+first+issue%22)
are self-contained and come with a clear definition of done. Start with [CONTRIBUTING.md](CONTRIBUTING.md).

## 📚 Learn more

- [Architecture guide](docs/architecture.md) - how the services are built, for changing the code
- [Observability guide](docs/observability.md) - metrics, dashboards, tracing across the outbox, what to watch
- [Logging guide](docs/logging.md) - the JSON log format, its fields, shipping to OpenSearch and searching
- [oncebox](https://github.com/dmitriy-iliyov/oncebox) - the outbox and inbox library behind these services
- [oncebox documentation](https://dmitriy-iliyov.github.io/oncebox-docs/) - configuration, guarantees, schema

## 📄 License

[Apache License 2.0](LICENSE)
