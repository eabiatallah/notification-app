package com.eaa.notification_app.event;

import java.time.Instant;

import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

@Document("consumed_events")
public record ConsumedEvent(
        @Id String id,
        String topic,
        int partition,
        long offset,
        String payload,
        Long userId,
        String email,
        DeliveryStatus status,
        int attempts,
        Instant receivedAt,
        Instant updatedAt,
        String failureCode) {

    public enum DeliveryStatus {
        PENDING, SENDING, SENT, FAILED
    }
}
