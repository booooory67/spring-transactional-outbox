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
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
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
    @DisplayName("IT redeliver() when the event exists should send it again with the original headers and payload")
    void redeliver_whenEventExists_shouldSendItAgainWithOriginalHeadersAndPayload() throws Exception {
        // given
        UUID eventId = UUID.fromString("00000000-0000-0000-0000-000000000010");
        String eventType = "order-created";
        String payloadType = "io.github.outbox.contract.OrderCreatedEvent";
        String payload = "{\"orderId\":42,\"customerId\":1001}";
        insertOutboxEvent(eventId, "PROCESSED", eventType, payloadType, payload);

        try (KafkaConsumer<String, String> consumer = consumer()) {
            // the original event was already sent/consumed; we seed it so redelivery is a true duplicate
            publishOriginal(eventId, eventType, payloadType, payload);
            ConsumerRecord<String, String> original = pollForEventId(consumer, eventId, 1);
            assertThat(original.value()).isEqualTo(payload);

            // when
            mvc.perform(post("/api/v1/admin/outbox-events/{id}/redeliver", eventId))
                    .andExpect(status().isAccepted());

            // then - redelivered record reuses the original id/type/payload_type/payload (no new id)
            ConsumerRecord<String, String> redelivered = pollForEventId(consumer, eventId, 2);
            assertThat(redelivered.value()).isEqualTo(payload);
            assertThat(headers(redelivered)).containsEntry("oncebox_event_id", eventId.toString());
            assertThat(headers(redelivered)).containsEntry("oncebox_event_type", eventType);
            assertThat(headers(redelivered)).containsEntry("oncebox_event_payload_type", payloadType);

            List<ConsumerRecord<String, String>> all = pollAllForEventId(consumer, eventId);
            assertThat(all).hasSize(2);
            assertThat(all).allSatisfy(record ->
                    assertThat(headers(record).get("oncebox_event_id")).isEqualTo(eventId.toString()));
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

    private static void publishOriginal(UUID eventId, String eventType, String payloadType, String payload) throws Exception {
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(properties)) {
            ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, payload);
            record.headers().add(new RecordHeader("oncebox_event_id", eventId.toString().getBytes(StandardCharsets.UTF_8)));
            record.headers().add(new RecordHeader("oncebox_event_type", eventType.getBytes(StandardCharsets.UTF_8)));
            record.headers().add(new RecordHeader("oncebox_event_payload_type", payloadType.getBytes(StandardCharsets.UTF_8)));
            producer.send(record).get();
        }
    }

    private static KafkaConsumer<String, String> consumer() {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "redelivery-test-" + UUID.randomUUID());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(properties);
        consumer.subscribe(List.of(TOPIC));
        return consumer;
    }

    private static ConsumerRecord<String, String> pollForEventId(KafkaConsumer<String, String> consumer, UUID eventId, int minCount) {
        List<ConsumerRecord<String, String>> matching = pollAllForEventId(consumer, eventId, minCount);
        return matching.getLast();
    }

    private static List<ConsumerRecord<String, String>> pollAllForEventId(KafkaConsumer<String, String> consumer, UUID eventId) {
        return pollAllForEventId(consumer, eventId, 2);
    }

    private static List<ConsumerRecord<String, String>> pollAllForEventId(KafkaConsumer<String, String> consumer, UUID eventId, int minCount) {
        List<ConsumerRecord<String, String>> matching = new ArrayList<>();
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
            for (ConsumerRecord<String, String> record : records) {
                if (eventId.toString().equals(headers(record).get("oncebox_event_id"))) {
                    matching.add(record);
                }
            }
            if (matching.size() >= minCount) {
                return matching;
            }
        }
        throw new AssertionError("Expected at least " + minCount + " Kafka record(s) for event id " + eventId + " but got " + matching.size());
    }

    private static Map<String, String> headers(ConsumerRecord<String, String> record) {
        Map<String, String> headers = new HashMap<>();
        for (Header header : record.headers()) {
            headers.put(header.key(), new String(header.value(), StandardCharsets.UTF_8));
        }
        return headers;
    }
}