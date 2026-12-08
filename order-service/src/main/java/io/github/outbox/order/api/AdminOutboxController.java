package io.github.outbox.order.api;

import io.github.outbox.order.domain.OutboxEventRedeliveryService;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/api/v1/admin/outbox-events")
@RequiredArgsConstructor
@ConditionalOnProperty(name = "app.admin.redelivery.enabled", havingValue = "true")
public class AdminOutboxController {

    private final OutboxEventRedeliveryService redeliveryService;

    @PostMapping("/{id}/redeliver")
    public ResponseEntity<Void> redeliver(@PathVariable("id") UUID id) {
        redeliveryService.redeliver(id);
        return ResponseEntity.accepted().build();
    }
}
