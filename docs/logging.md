# Logging

Both services write one JSON object per log line, ready for a log shipper, and the compose stacks ship those lines
to OpenSearch. This guide covers the format, the fields to search on, and how the lines get from a service to
OpenSearch Dashboards.

## Contents

- [Formats and profiles](#formats-and-profiles)
- [A log line](#a-log-line)
- [Fields](#fields)
- [From a file to OpenSearch](#from-a-file-to-opensearch)
- [Searching](#searching)
- [Adding a log line](#adding-a-log-line)

## Formats and profiles

| Profile | Console | File |
|---|---|---|
| *(none)* | JSON lines | - |
| `local` | Spring Boot's plain text, for a person reading the console | - |
| `json-file` | unchanged: JSON lines, or plain text with `local` | JSON lines in `<app.logging.json-file.dir>/<application>.json` |

`json-file` combines with the others: `local,json-file` prints plain text and still writes JSON lines for the
shipper. The file rolls over daily and at 50 MB, is compressed when it rolls, and is kept for 7 days and at most
1 GB. The directory defaults to `logs` under the working directory; set `APP_LOGGING_JSON_FILE_DIR` to change it.

The format is set in each service's `logback-spring.xml`, with the
[logstash-logback-encoder](https://github.com/logfellow/logstash-logback-encoder).

## A log line

An order created through the API, as the order service writes it:

```json
{
  "@timestamp": "2026-11-26T10:15:30.412+01:00",
  "@version": "1",
  "message": "Order created orderId=42 customerId=1001 total=26.25",
  "logger_name": "io.github.outbox.order.domain.OrderService",
  "thread_name": "http-nio-8080-exec-3",
  "level": "INFO",
  "level_value": 20000,
  "correlationId": "checkout-1",
  "customerId": "1001",
  "orderId": "42",
  "traceId": "6a1f0e6c3b9d4f2a8e7c5b3a1d9f0e2c",
  "spanId": "4f2a8e7c5b3a1d9f",
  "application": "order-service"
}
```

An exception adds `stack_trace`, root cause first and cut to 30 frames per cause, so one failure stays one
document in OpenSearch.

## Fields

**Every line, both services:**

| Field | Meaning |
|---|---|
| `@timestamp` | when the line was written, with the service's offset |
| `level`, `level_value` | the level, as text and as a number to compare (`ERROR` = 40000) |
| `application` | `order-service` or `notification-service` |
| `logger_name`, `thread_name` | the class and the thread that wrote it |
| `message` | the message; the important values are repeated in it as `key=value` for a reader of the plain console |
| `traceId`, `spanId` | the trace and span of the work in progress, when there is one: a request, a consumed event |

**`order-service`, during a request:**

| Field | Set by | Meaning |
|---|---|---|
| `correlationId` | `CorrelationIdFilter` | `X-Correlation-Id` of the request, or the UUID generated for it; returned in the response header |
| `customerId` | `OrderService` | the customer the order belongs to, as soon as it is known |
| `orderId` | `OrderService` | the order the request works on, once it has an id |

The keys stay set until the request ends, so the lines written after the service returns - by the exception
handler, for example - name the order too. The filter clears the MDC when the request ends, so nothing leaks to the
next request on the same thread.

**`notification-service`, while an event is handled:**

| Field | Set by | Meaning |
|---|---|---|
| `eventId` | `ConsumerLogContext` | `oncebox_event_id` message header, converted to a string (UTF-8 if supplied as bytes); omitted when the header is absent |
| `eventType` | `ConsumerLogContext` | `oncebox_event_type` message header, converted to a string (UTF-8 if supplied as bytes); omitted when the header is absent |
| `orderId` | `ConsumerLogContext` | `orderId` from the `OrderEvent` payload, converted to a string; omitted when the payload is null |
| `customerId` | `ConsumerLogContext` | `customerId` from the `OrderEvent` payload, converted to a string; omitted when the payload is null |
| `correlationId` | `ConsumerLogContext` | `correlationId` from the `OrderEvent` payload; omitted when the payload or value is null |
| `originTraceId` | `ConsumerLogContext` | Trace ID parsed from the payload's W3C `traceparent`; omitted when the payload is null or the trace parent is missing or invalid |

The keys stay set while the event is handled, including while the handling span is active. `ConsumerLogContext` removes exactly the keys it added when the listener finishes handling the event, even if handling fails, leaving other MDC keys, such as tracing fields, untouched.

The outbox pollers run outside any request; their lines carry no request fields. The correlation id travels on in
the event payload, and the notification service writes it in its own messages.

## From a file to OpenSearch

```mermaid
flowchart LR
    S1[order-service] --> F1[(order-service.json)]
    S2[notification-service] --> F2[(notification-service.json)]
    F1 --> FB[Fluent Bit<br/>tail]
    F2 --> FB
    FB --> OS[(OpenSearch<br/>service-logs-YYYY.MM.DD)]
    OS --> D[OpenSearch Dashboards]
```

- The services run with the `json-file` profile. In the servlet stack their files are in a shared volume. The
  observability profile of the root compose file reads the `logs` directory of the repository, so a service started
  on the host is pointed there with `APP_LOGGING_JSON_FILE_DIR=$PWD/logs`: Maven runs it in its module directory,
  where the default `logs` would end up.
- [Fluent Bit](../monitoring/fluent-bit/fluent-bit.conf) tails `*.json` in that directory, parses each line as
  JSON and sends it to OpenSearch. Its read positions and unsent chunks are kept on disk, and failed sends are
  retried while OpenSearch is unavailable. This provides at-least-once delivery: if Fluent Bit crashes after
  OpenSearch accepts a chunk but before the delivery is recorded, some log lines may be sent again.
- Lines go to one index a day, `service-logs-YYYY.MM.DD`. The
  [index template](../monitoring/opensearch/index-template.json) maps the common fields and every other string as
  a keyword, so MDC fields are searchable as they are; the [ISM policy](../monitoring/opensearch/ism-policy.json)
  deletes an index 7 days after it is created.
- `ingested_at` is when Fluent Bit read the line; `@timestamp` stays the time the service wrote it.

OpenSearch and OpenSearch Dashboards listen only on `127.0.0.1` and run without the security plugin: they are
meant for a developer's machine, not for an environment reachable by others.

## Searching

Open OpenSearch Dashboards (http://localhost:5601 for the root file, http://localhost:5701 for the servlet stack),
then **Discover**. The `service-logs-*` index pattern is the default; the saved searches are under **Open**:

| Saved search | Query |
|---|---|
| Orders created | `application:"order-service" and message:"Order created"` |
| Orders cancelled | `application:"order-service" and message:"Order cancelled"` |
| Order across both services | `orderId:*`, narrowed with `and orderId:42` |
| Order service errors | `application:"order-service" and level:"ERROR"` |

A few more queries that are worth knowing:

```text
correlationId:"checkout-1"                          # every line of one request
traceId:"6a1f0e6c3b9d4f2a8e7c5b3a1d9f0e2c"          # one trace, both services
application:"notification-service" and level:"WARN"
logger_name:io.github.dmitriyiliyov.oncebox*        # what the outbox and inbox themselves report
application:"notification-service" and eventId:"<event-id>"  # every line about one event
```

A `traceId` found in a log line opens the same trace in Grafana: **Explore → Tempo → TraceQL**, paste the id.

## Adding a log line

- Log with SLF4J placeholders (`log.info("Order cancelled orderId={}", id)`), never with string concatenation.
- Put the identifiers a reader would search for in the message as `key=value`, even when they are in the MDC: the
  plain-text console of the `local` profile shows the message only.
- A new MDC key is set as close to where the value becomes known as possible and removed - or left to the request
  filter - when the work ends. It becomes a keyword field in OpenSearch without any change to the template.
- `INFO` is for what happened to an order or an event; `DEBUG` for detail that would flood the index under load;
  `WARN` and `ERROR` for what someone should look at, with the exception passed as the last argument so the stack
  trace is kept.
