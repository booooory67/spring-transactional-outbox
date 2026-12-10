package io.github.outbox.order.domain;

import io.github.outbox.order.config.OrderEventsTopicProperties;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Service
@RequiredArgsConstructor
public class OutboxEventRedeliveryService {

    static final String HEADER_EVENT_ID = "oncebox_event_id";
    static final String HEADER_EVENT_TYPE = "oncebox_event_type";
    static final String HEADER_PAYLOAD_TYPE = "oncebox_event_payload_type";

    private static final long SEND_TIMEOUT_SECONDS = 10;

    private final JdbcClient jdbc;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final OrderEventsTopicProperties topicProperties;

    /**
     * Sends an outbox event to Kafka again with its original id and headers.
     *
     * @param id id of the outbox event
     * @throws OutboxEventNotFoundException if there is no outbox event with this id
     */
    public void redeliver(UUID id) {
        OutboxEventRow event = jdbc.sql("""
                        SELECT id, event_type, payload_type, payload
                        FROM outbox_events
                        WHERE id = :id
                        """)
                .param("id", id)
                .query((rs, rowNum) -> new OutboxEventRow(
                        rs.getObject("id", UUID.class),
                        rs.getString("event_type"),
                        rs.getString("payload_type"),
                        rs.getString("payload")
                ))
                .optional()
                .orElseThrow(() -> new OutboxEventNotFoundException(id));

        ProducerRecord<String, String> record = new ProducerRecord<>(topicProperties.name(), event.payload());
        record.headers().add(new RecordHeader(HEADER_EVENT_ID, event.id().toString().getBytes(StandardCharsets.UTF_8)));
        record.headers().add(new RecordHeader(HEADER_EVENT_TYPE, event.eventType().getBytes(StandardCharsets.UTF_8)));
        record.headers().add(new RecordHeader(HEADER_PAYLOAD_TYPE, event.payloadType().getBytes(StandardCharsets.UTF_8)));

        try {
            kafkaTemplate.send(record).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while redelivering outbox event " + id, e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("Failed to redeliver outbox event " + id, e);
        }
    }
}
