package com.eaa.notification_app.service;

import com.eaa.notification_app.event.ConsumedEvent;
import com.eaa.notification_app.event.ConsumedEvent.DeliveryStatus;
import com.eaa.notification_app.event.UserCreatedEvent;
import com.eaa.notification_app.repository.ConsumedEventRepository;

import java.time.Instant;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class ConsumedEventStore {

    private final ConsumedEventRepository repository;
    private final MongoTemplate mongoTemplate;

    public ConsumedEventStore(ConsumedEventRepository repository, MongoTemplate mongoTemplate) {
        this.repository = repository;
        this.mongoTemplate = mongoTemplate;
    }

    public ConsumedEvent beginAttempt(ConsumerRecord<String, String> record) {
        // Dedup key is the Kafka coordinate (topic:partition:offset): dedups redelivery, not duplicate producer publishes.
        String id = record.topic() + ":" + record.partition() + ":" + record.offset();
        var previous = repository.findById(id);
        if (previous.isPresent()) {
            return reattempt(previous.get(), record, id);
        }
        // Insert (not save/upsert) so a concurrent first attempt raises DuplicateKeyException instead of silently overwriting.
        Instant now = Instant.now();
        var pending = new ConsumedEvent(id, record.topic(), record.partition(), record.offset(),
                record.value(), null, null, DeliveryStatus.PENDING, 1, now, now, null);
        try {
            return mongoTemplate.insert(pending);
        } catch (DuplicateKeyException exception) {
            log.warn("Concurrent first attempt detected for event {}; deferring to the winning insert", id);
            return repository.findById(id).orElseThrow(() -> exception);
        }
    }

    private ConsumedEvent reattempt(ConsumedEvent previous, ConsumerRecord<String, String> record, String id) {
        if (previous.status() == DeliveryStatus.SENT) {
            return previous;
        }
        // SENDING means a prior crash occurred between the SMTP call and markSent; surface it as a possible duplicate send.
        if (previous.status() == DeliveryStatus.SENDING) {
            log.warn("Redelivering event {} that was previously in SENDING state; "
                    + "a duplicate welcome email may already have been sent", id);
        }
        var pending = new ConsumedEvent(id, record.topic(), record.partition(), record.offset(),
                record.value(), null, null, DeliveryStatus.PENDING, previous.attempts() + 1,
                previous.receivedAt(), Instant.now(), null);
        return repository.save(pending);
    }

    // Persisted right before the SMTP call so a mid-send crash leaves visible evidence instead of looking untried.
    public ConsumedEvent markSending(ConsumedEvent consumed, UserCreatedEvent event) {
        return update(consumed, event, DeliveryStatus.SENDING, null);
    }

    public void markSent(ConsumedEvent consumed, UserCreatedEvent event) {
        update(consumed, event, DeliveryStatus.SENT, null);
    }

    public void markFailed(ConsumedEvent consumed, UserCreatedEvent event, String failureCode) {
        update(consumed, event, DeliveryStatus.FAILED, failureCode);
    }

    private ConsumedEvent update(ConsumedEvent consumed, UserCreatedEvent event,
                        DeliveryStatus status, String failureCode) {
        return repository.save(new ConsumedEvent(consumed.id(), consumed.topic(), consumed.partition(),
                consumed.offset(), consumed.payload(), event == null ? null : event.userId(),
                event == null ? null : event.email(), status, consumed.attempts(),
                consumed.receivedAt(), Instant.now(), failureCode));
    }
}
