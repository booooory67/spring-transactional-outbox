package io.github.outbox.order.api;

import io.github.outbox.order.domain.OutboxEventNotFoundException;
import io.github.outbox.order.domain.OutboxEventRedeliveryService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;

import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(AdminOutboxController.class)
@Import(AdminOutboxControllerIntegrationTest.FixedClockConfiguration.class)
@TestPropertySource(properties = "app.admin.redelivery.enabled=true")
class AdminOutboxControllerIntegrationTest {

    private static final Instant NOW = Instant.parse("2026-11-14T10:15:30Z");

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private OutboxEventRedeliveryService redeliveryService;

    @Test
    @DisplayName("IT redeliver() when the event exists should answer 202")
    void redeliver_whenEventExists_shouldAnswer202() throws Exception {
        // given
        UUID eventId = UUID.fromString("00000000-0000-0000-0000-000000000001");

        // when / then
        mvc.perform(post("/api/v1/admin/outbox-events/{id}/redeliver", eventId))
                .andExpect(status().isAccepted());

        verify(redeliveryService).redeliver(eventId);
    }

    @Test
    @DisplayName("IT redeliver() when the event does not exist should answer the outbox-event-not-found problem")
    void redeliver_whenEventDoesNotExist_shouldAnswerOutboxEventNotFoundProblem() throws Exception {
        // given
        UUID eventId = UUID.fromString("00000000-0000-0000-0000-000000000099");
        doThrow(new OutboxEventNotFoundException(eventId)).when(redeliveryService).redeliver(eventId);

        // when / then
        mvc.perform(post("/api/v1/admin/outbox-events/{id}/redeliver", eventId))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.type").value("https://spring-transactional-outbox/errors/outbox-event-not-found"))
                .andExpect(jsonPath("$.title").value("Outbox event not found"))
                .andExpect(jsonPath("$.detail").value("Outbox event " + eventId + " not found"))
                .andExpect(jsonPath("$.path").value("/api/v1/admin/outbox-events/" + eventId + "/redeliver"))
                .andExpect(jsonPath("$.timestamp").value("2026-11-14T10:15:30Z"));
    }

    @TestConfiguration
    static class FixedClockConfiguration {

        @Bean
        Clock clock() {
            return Clock.fixed(NOW, ZoneOffset.UTC);
        }
    }
}
