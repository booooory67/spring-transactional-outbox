package io.github.outbox.order.domain;

import io.github.outbox.order.api.AdminOutboxController;
import io.github.outbox.order.api.OrderExceptionHandler;
import io.github.outbox.order.config.OrderEventsTopicProperties;
import io.github.outbox.order.support.OrderSchema;
import io.github.outbox.order.support.RequiresDocker;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import javax.sql.DataSource;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@Testcontainers
@RequiresDocker
@SpringBootTest(classes = OutboxEventRedeliveryIntegrationTest.Application.class,
    webEnvironment = SpringBootTest.WebEnvironment.MOCK,
    properties = {
        "spring.config.name=outbox-redelivery-test",
        "app.admin.redelivery.enabled=true"
    })
@AutoConfigureMockMvc
class OutboxEventRedeliveryIntegrationTest {

    private static final Instant NOW = Instant.parse("2026-11-14T10:15:30Z");
    private static final String TOPIC = "order-events";

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static final KafkaContainer KAFKA =
        new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    private static final String OUTBOX_EVENTS_DDL = """
            CREATE TABLE IF NOT EXISTS outbox_events (
                id UUID PRIMARY KEY,
                status VARCHAR(50) NOT NULL,
                event_type VARCHAR(255) NOT NULL,
                payload_type VARCHAR(255) NOT NULL,
                payload TEXT NOT NULL,
                retry_count INTEGER NOT NULL,
                next_retry_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
                created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
                lock_token UUID
            )
            """;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("app.kafka.order-events.name", () -> TOPIC);
        registry.add("app.kafka.order-events.partitions", () -> 1);
        registry.add("app.kafka.order-events.replicas", () -> 1);
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    @EnableConfigurationProperties(OrderEventsTopicProperties.class)
    @Import({OutboxEventRedeliveryService.class, AdminOutboxController.class, OrderExceptionHandler.class})
    static class Application {

        @Bean
        DataSource dataSource() {
            return OrderSchema.dataSource(POSTGRES);
        }

        @Bean
        Clock clock() {
            return Clock.fixed(NOW, ZoneOffset.UTC);
        }
    }

    @Autowired
    private MockMvc mvc;

    private JdbcClient jdbc;

    @BeforeAll
    static void createOutboxTable() {
        JdbcClient.create(OrderSchema.dataSource(POSTGRES)).sql(OUTBOX_EVENTS_DDL).update();
    }

    @BeforeEach
    void setUp() {
        jdbc = JdbcClient.create(OrderSchema.dataSource(POSTGRES));
        jdbc.sql("TRUNCATE outbox_events").update();
    }

    @Test
    @DisplayName("redeliver() when the event exists should send it again with the original id, type, payload type and payload")
    void redeliver_whenEventExists_shouldSendItAgainWithOriginalHeadersAndPayload() throws Exception {
        // given: an event that was already sent, so it is in the outbox table
        UUID eventId = UUID.fromString("00000000-0000-0000-0000-000000000010");
        String eventType = "order-created";
        String payloadType = "io.github.outbox.contract.OrderCreatedEvent";
        String payload = "{\"orderId\":42,\"customerId\":1001}";
        insertOutboxEvent(eventId, "PROCESSED", eventType, payloadType, payload);

        try (KafkaConsumer<String, String> consumer = consumer()) {
            // when
            mvc.perform(post("/api/v1/admin/outbox-events/{id}/redeliver", eventId))
                .andExpect(status().isAccepted());

            // then: exactly one record reaches the topic, carrying the original id, type and payload
            List<ConsumerRecord<String, String>> records = pollAllForEventId(consumer, eventId, 1);
            assertThat(records).hasSize(1);

            ConsumerRecord<String, String> redelivered = records.get(0);
            assertThat(redelivered.value()).isEqualTo(payload);
            assertThat(headers(redelivered)).containsEntry("oncebox_event_id", eventId.toString());
            assertThat(headers(redelivered)).containsEntry("oncebox_event_type", eventType);
            assertThat(headers(redelivered)).containsEntry("oncebox_event_payload_type", payloadType);
        }
    }

    private void insertOutboxEvent(UUID id, String status, String eventType, String payloadType, String payload) {
        jdbc.sql("""
                        INSERT INTO outbox_events (id, status, event_type, payload_type, payload, retry_count)
                        VALUES (:id, :status, :eventType, :payloadType, :payload, 0)
                        """)
            .param("id", id)
            .param("status", status)
            .param("eventType", eventType)
            .param("payloadType", payloadType)
            .param("payload", payload)
            .update();
    }

    private static KafkaConsumer<String, String> consumer() {
        Map<String, Object> properties = new HashMap<>();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "redelivery-test-" + UUID.randomUUID());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(properties);
        consumer.subscribe(List.of(TOPIC));
        return consumer;
    }

    /**
     * Polls until at least {@code expected} records for the event id have arrived, keeping every matching record
     * read along the way. Records are collected in one list, so none is dropped between polls.
     */
    private static List<ConsumerRecord<String, String>> pollAllForEventId(KafkaConsumer<String, String> consumer,
                                                                          UUID eventId, int expected) {
        List<ConsumerRecord<String, String>> matching = new ArrayList<>();
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline && matching.size() < expected) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
            for (ConsumerRecord<String, String> record : records) {
                if (eventId.toString().equals(headers(record).get("oncebox_event_id"))) {
                    matching.add(record);
                }
            }
        }
        assertThat(matching).as("records for event id %s", eventId).hasSizeGreaterThanOrEqualTo(expected);
        return matching;
    }

    private static Map<String, String> headers(ConsumerRecord<String, String> record) {
        Map<String, String> headers = new HashMap<>();
        for (Header header : record.headers()) {
            headers.put(header.key(), new String(header.value(), java.nio.charset.StandardCharsets.UTF_8));
        }
        return headers;
    }
}
