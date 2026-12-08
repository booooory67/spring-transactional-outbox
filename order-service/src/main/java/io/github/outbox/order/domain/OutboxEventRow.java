package io.github.outbox.order.domain;

import java.util.UUID;

/**
 * An outbox event as it is stored, with only the data needed to send it again.
 */
public record OutboxEventRow(UUID id, String eventType, String payloadType, String payload) {
}
