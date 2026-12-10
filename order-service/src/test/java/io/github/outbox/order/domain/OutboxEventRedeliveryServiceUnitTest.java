package io.github.outbox.order.domain;

import io.github.outbox.order.config.OrderEventsTopicProperties;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OutboxEventRedeliveryServiceUnitTest {

    @Mock
    private JdbcClient jdbc;

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    @Test
    @DisplayName("UT redeliver() when the event exists should send it to the configured topic with original headers and payload")
    void redeliver_whenEventExists_shouldSendItWithOriginalHeadersAndPayload() throws Exception {
        // given
        UUID eventId = UUID.fromString("00000000-0000-0000-0000-000000000010");
        OutboxEventRow row = new OutboxEventRow(eventId, "order-created",
                "io.github.outbox.contract.OrderCreatedEvent", "{\"orderId\":42}");
        OutboxEventRedeliveryService tested = new OutboxEventRedeliveryService(
                jdbc, kafkaTemplate, new OrderEventsTopicProperties("order-events", 3, (short) 1));
        mockLookup(row);

        CompletableFuture<SendResult<String, String>> future = CompletableFuture.completedFuture(null);
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(future);

        // when
        tested.redeliver(eventId);

        // then
        ArgumentCaptor<ProducerRecord<String, String>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(captor.capture());
        ProducerRecord<String, String> record = captor.getValue();
        assertThat(record.topic()).isEqualTo("order-events");
        assertThat(record.value()).isEqualTo("{\"orderId\":42}");
        assertThat(headers(record)).containsEntry("oncebox_event_id", eventId.toString());
        assertThat(headers(record)).containsEntry("oncebox_event_type", "order-created");
        assertThat(headers(record)).containsEntry("oncebox_event_payload_type",
                "io.github.outbox.contract.OrderCreatedEvent");
    }

    @Test
    @DisplayName("UT redeliver() when the event does not exist should throw OutboxEventNotFoundException")
    void redeliver_whenEventDoesNotExist_shouldThrowOutboxEventNotFoundException() {
        // given
        UUID eventId = UUID.fromString("00000000-0000-0000-0000-000000000099");
        OutboxEventRedeliveryService tested = new OutboxEventRedeliveryService(
                jdbc, kafkaTemplate, new OrderEventsTopicProperties("order-events", 3, (short) 1));
        mockLookup(null);

        // when / then
        assertThatThrownBy(() -> tested.redeliver(eventId))
                .isInstanceOf(OutboxEventNotFoundException.class)
                .hasMessage("Outbox event " + eventId + " not found");
    }

    @Test
    @DisplayName("UT redeliver() when the Kafka send fails should throw IllegalStateException")
    void redeliver_whenKafkaSendFails_shouldThrowIllegalStateException() {
        // given
        UUID eventId = UUID.fromString("00000000-0000-0000-0000-000000000011");
        OutboxEventRow row = new OutboxEventRow(eventId, "order-created",
            "io.github.outbox.contract.OrderCreatedEvent", "{\"orderId\":43}");
        OutboxEventRedeliveryService tested = new OutboxEventRedeliveryService(
            jdbc, kafkaTemplate, new OrderEventsTopicProperties("order-events", 3, (short) 1));
        mockLookup(row);

        CompletableFuture<SendResult<String, String>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("broker unavailable"));
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(failed);

        // when / then
        assertThatThrownBy(() -> tested.redeliver(eventId))
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("Failed to redeliver outbox event " + eventId);
    }

    @Test
    @DisplayName("UT redeliver() when the thread is interrupted should throw IllegalStateException and keep the interrupt flag")
    void redeliver_whenInterrupted_shouldThrowIllegalStateExceptionAndKeepInterruptFlag() {
        // given
        UUID eventId = UUID.fromString("00000000-0000-0000-0000-000000000012");
        OutboxEventRow row = new OutboxEventRow(eventId, "order-created",
            "io.github.outbox.contract.OrderCreatedEvent", "{\"orderId\":44}");
        OutboxEventRedeliveryService tested = new OutboxEventRedeliveryService(
            jdbc, kafkaTemplate, new OrderEventsTopicProperties("order-events", 3, (short) 1));
        mockLookup(row);

        CompletableFuture<SendResult<String, String>> pending = new CompletableFuture<>();
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(pending);

        // when / then
        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(() -> tested.redeliver(eventId))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Interrupted while redelivering outbox event " + eventId);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void mockLookup(OutboxEventRow row) {
        JdbcClient.StatementSpec statement = mock(JdbcClient.StatementSpec.class);
        JdbcClient.MappedQuerySpec mapped = mock(JdbcClient.MappedQuerySpec.class);
        when(jdbc.sql(anyString())).thenReturn(statement);
        when(statement.param(anyString(), any())).thenReturn(statement);
        when(statement.query(any(org.springframework.jdbc.core.RowMapper.class))).thenReturn(mapped);
        when(mapped.optional()).thenReturn(Optional.ofNullable(row));
    }

    private static Map<String, String> headers(ProducerRecord<String, String> record) {
        Map<String, String> headers = new HashMap<>();
        for (Header header : record.headers()) {
            headers.put(header.key(), new String(header.value(), StandardCharsets.UTF_8));
        }
        return headers;
    }
}
