package io.github.outbox.order.domain;

import java.util.UUID;

public class OutboxEventNotFoundException extends RuntimeException {

    public OutboxEventNotFoundException(UUID eventId) {
        super("Outbox event %s not found".formatted(eventId));
    }
}
