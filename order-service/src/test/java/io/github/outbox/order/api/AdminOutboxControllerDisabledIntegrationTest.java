package io.github.outbox.order.api;

import io.github.outbox.order.domain.OrderService;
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

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(OrderController.class)
@Import({AdminOutboxControllerDisabledIntegrationTest.FixedClockConfiguration.class, OrderExceptionHandler.class})
@TestPropertySource(properties = "app.admin.redelivery.enabled=false")
class AdminOutboxControllerDisabledIntegrationTest {

    private static final Instant NOW = Instant.parse("2026-11-14T10:15:30Z");

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private OrderService orderService;

    @MockitoBean
    private OutboxEventRedeliveryService redeliveryService;

    @Test
    @DisplayName("IT redeliver() when the switch is off should answer 404 for an unknown URL")
    void redeliver_whenSwitchIsOff_shouldAnswer404() throws Exception {
        // given
        UUID eventId = UUID.fromString("00000000-0000-0000-0000-000000000001");

        // when / then
        mvc.perform(post("/api/v1/admin/outbox-events/{id}/redeliver", eventId))
                .andExpect(status().isNotFound());
    }

    @TestConfiguration
    static class FixedClockConfiguration {

        @Bean
        Clock clock() {
            return Clock.fixed(NOW, ZoneOffset.UTC);
        }
    }
}
