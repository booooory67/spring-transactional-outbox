# Observability

What the services expose, where it is collected, and what to look at when something is off. Logs have a guide of
their own: [logging.md](logging.md).

## Contents

- [The stack](#the-stack)
- [Endpoints of the services](#endpoints-of-the-services)
- [Metrics](#metrics)
- [Dashboards](#dashboards)
- [Tracing](#tracing)
- [Health](#health)
- [What to watch](#what-to-watch)

## The stack

`--profile observability` on either compose file adds the monitoring of
[`monitoring/compose.yml`](../monitoring/compose.yml):

```mermaid
flowchart LR
    OS1[order-service] -- "/actuator/prometheus" --> P[Prometheus]
    NS1[notification-service] -- "/actuator/prometheus" --> P
    E[postgres exporters] --> P
    OS1 -- OTLP --> T[Tempo]
    NS1 -- OTLP --> T
    OS1 -- JSON lines --> FB[Fluent Bit] --> O[OpenSearch]
    NS1 -- JSON lines --> FB
    P --> G[Grafana]
    T --> G
    O --> OD[OpenSearch Dashboards]
```

| Tool | Root file | Servlet stack | Configured in |
|---|---|---|---|
| Prometheus, scraping every 15 s | http://localhost:9090 | http://localhost:9190 | [`monitoring/prometheus`](../monitoring/prometheus) |
| Grafana (`admin` / `admin`) | http://localhost:3000 | http://localhost:3100 | [`monitoring/grafana`](../monitoring/grafana) |
| Tempo, OTLP over HTTP | http://localhost:4318 | http://localhost:4418 | [`monitoring/tempo/tempo.yaml`](../monitoring/tempo/tempo.yaml) |
| OpenSearch | http://localhost:9200 | http://localhost:9210 | [`monitoring/opensearch`](../monitoring/opensearch) |
| OpenSearch Dashboards | http://localhost:5601 | http://localhost:5701 | [`monitoring/opensearch-dashboards`](../monitoring/opensearch-dashboards) |

With the root file Prometheus scrapes the services started on the host (`host.docker.internal:8080` and `:8081`);
with the servlet stack it scrapes the containers. Each PostgreSQL database has an exporter of its own.

## Endpoints of the services

| Endpoint | What |
|---|---|
| `/actuator/health`, `/actuator/health/liveness`, `/actuator/health/readiness` | health of every component, and the probes |
| `/actuator/prometheus` | every metric in the Prometheus format |

Every metric carries an `application` tag with the service name, so one Prometheus and one dashboard serve both
services and any number of instances.

## Metrics

### Outbox - `order-service`

oncebox registers the counters when `oncebox.outbox.metrics.enabled` is on, and the gauges when
`oncebox.outbox.metrics.gauge.enabled` is on as well. The gauges are counted in the database and cached
(`oncebox.outbox.metrics.gauge.cache.enabled`), so a scrape does not turn into a query per series.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `outbox_events` | gauge | | rows in `outbox_events` |
| `outbox_events_by_event_type_and_status` | gauge | `event_type`, `status` | rows waiting to be sent, by type and status: `pending`, `in_process` |
| `outbox_events_rate_total` | counter | `event_type`, `status` | events published, by type; reported with `status="processed"` only |
| `outbox_events_by_action_type_rate_total` | counter | `action_type` | maintenance done on the table: recovered, cleaned up, moved to the DLQ |
| `outbox_dlq_events_by_event_type_and_status` | gauge | `event_type`, `status` | rows in `outbox_dlq_events` still to be dealt with: `moved`, `to_retry`, `in_process` |
| `outbox_dlq_events_by_action_type_rate_total` | counter | `action_type` | what the DLQ jobs did |

### Pollers and jobs - both services

Every oncebox task - a poller per event type, stuck recovery, clean-up, the DLQ jobs, the inbox clean-up - is
measured under its `task_type`:

| Metric | Meaning |
|---|---|
| `oncebox_polling_delay_milliseconds` | the delay before the task's next run; for an adaptive poller it grows after every batch that is not full |
| `oncebox_task_processing_duration_seconds` | how long a run took |
| `oncebox_succeeded_tasks_total`, `oncebox_failed_tasks_total` | runs by outcome |

### Inbox - `notification-service`

`inbox_events_total{type}` counts what the inbox did with the events it received; see
[Reading the inbox](../README.md#reading-the-inbox) in the README for the meaning of each type and how to
read the dashboard's overview.

### The services' own

| Metric | Labels | Meaning |
|---|---|---|
| `orders_creation_rejected_total` | `reason` | order creations turned away: `global`, `per_ip`, `per_customer` by the rate limits, `bulkhead` when too many run at once |

### From Spring Boot and its libraries

The usual Spring Boot metrics are there and are used by the dashboards: `http_server_requests_seconds` (with a histogram
in the order service, so its percentiles are computed in Prometheus), `hikaricp_connections_*`, `jvm_*`, `process_*`;
`spring_kafka_template_seconds` for every Kafka send, `spring_kafka_listener_seconds` for every record the listener
handles, and `kafka_consumer_fetch_manager_records_lag` for the consumer lag.

## Dashboards

Grafana is provisioned with the Prometheus and Tempo data sources and five dashboards from
[`monitoring/grafana/dashboards`](../monitoring/grafana/dashboards):

| Dashboard | Answers |
|---|---|
| **Outbox** | Is the outbox keeping up? Pending and in-process events, publishing rate by type, Kafka send latency and failures, the pollers' delays and runs, maintenance and the DLQ. Filter by service and event type. |
| **Inbox** | Is the consumer keeping up, and what is it skipping? Events handled, duplicates, failures, the dead letter topic, the consumer lag by partition, the inbox clean-up. |
| **Orders and notifications** | What is the business doing? Orders placed and cancelled, creations turned away and why, the HTTP API by endpoint and status, connection pools, JVM. |
| **PostgreSQL** | Is the database healthy? Connections, transactions, cache hit ratio, deadlocks, the size, dead rows and vacuum of every table - the outbox and inbox tables among them. |
| **Traces** | How slow is the order API, and why? Latency with exemplars that open the trace of a request, recent and failed traces of both services. |

The dashboards are read-only in Grafana; see [CONTRIBUTING](../CONTRIBUTING.md#running-the-stack-in-docker) for how
to change one.

## Tracing

Both services trace with Micrometer Tracing over OpenTelemetry. Every request and every consumed record gets a
span; the ids reach the logs as `traceId` and `spanId` whether spans are exported or not.

Spans are exported over OTLP once `MANAGEMENT_OTLP_TRACING_ENDPOINT` points at a collector - Tempo in the
observability profile. In the servlet stack the endpoint is preset to its Tempo and
`TRACING_EXPORT_ENABLED=true` switches the export on; a service on the host is given
`MANAGEMENT_OTLP_TRACING_ENDPOINT=http://localhost:4318/v1/traces`. `TRACING_SAMPLING_PROBABILITY` (default `1.0`)
lowers the share of requests traced.

**Across the outbox.** An event is not sent by the request that wrote it but by a poller, later, on another
thread, so the Kafka send cannot continue the request's trace. Instead the order service puts the W3C
`traceparent` of the request into the event payload, and the notification service handles the event in an
`order-event.handle` span that **links** to it. In Tempo the trace of `POST /api/v1/orders` and the trace of its
notification are two traces, one span apart by a link: open the handling span and follow the link to the request
that caused it. An event without a valid `traceparent` is handled in a plain span.

## Health

| Indicator | Service | Down or out of service when |
|---|---|---|
| `db` | both | the database does not answer |
| `kafka` | both | the broker does not answer within 3 s |
| `outbox` | `order-service` | `OUT_OF_SERVICE`: the oldest pending event has been pending, since it was last touched, for longer than 5 min; `DOWN`: an event has been `IN_PROCESS` for longer than 135 s |

Readiness includes only `db`: an order service without Kafka still accepts orders, and the outbox keeps their
events. `kafka` and `outbox` are reported for alerting and for a person; to take an instance whose outbox falls
behind out of rotation, add `outbox` to `management.endpoint.health.group.readiness.include`.

## What to watch

| Symptom | Where | Usually |
|---|---|---|
| Pending outbox events grow | Outbox: *Pending*, *Kafka sends by result* | Kafka is away or slow; the events wait and are sent when it is back |
| An event stays in process | Outbox: *In process*; `outbox` health `DOWN` | a send hangs; stuck recovery returns it after 10 minutes |
| Events in the DLQ | Outbox: *In the DLQ* | an event type failed all its retries; inspect it through the DLQ API |
| Consumer lag grows | Inbox: *Consumer lag by partition* | the notification service is down, or its database is, and records wait |
| Records on the dead letter topic | Inbox: *Sent to the dead letter topic* | an event that can never be handled: an unknown type, a bad id or payload |
| Order creations turned away | Orders and notifications: *Order creations turned away by reason* | a client over its limit, or more concurrent creations than the bulkhead allows |
| Slow order API | Traces: *Order API latency*, then an exemplar | follow the trace to the slow span |
