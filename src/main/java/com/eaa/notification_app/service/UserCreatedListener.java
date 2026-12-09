package com.eaa.notification_app.service;

import com.eaa.notification_app.config.KafkaConsumerConfig;
import com.eaa.notification_app.event.ConsumedEvent.DeliveryStatus;
import com.eaa.notification_app.event.UserCreatedEvent;
import jakarta.validation.Validator;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.mail.MailException;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

@Slf4j
@Component
public class UserCreatedListener {

    private final JsonMapper jsonMapper;
    private final Validator validator;
    private final RegistrationEmailService emailService;
    private final ConsumedEventStore eventStore;

    public UserCreatedListener(JsonMapper jsonMapper, Validator validator,
                               RegistrationEmailService emailService, ConsumedEventStore eventStore) {
        this.jsonMapper = jsonMapper;
        this.validator = validator;
        this.emailService = emailService;
        this.eventStore = eventStore;
    }

    @KafkaListener(topics = KafkaConsumerConfig.USER_CREATED_TOPIC)
    public void onUserCreated(ConsumerRecord<String, String> record) {
        var consumed = eventStore.beginAttempt(record);
        if (consumed.status() == DeliveryStatus.SENT) {
            log.info("Skipping already delivered event {}", consumed.id());
            return;
        }
        UserCreatedEvent event;
        try {
            event = jsonMapper.readValue(record.value(), UserCreatedEvent.class);
        } catch (JacksonException | IllegalArgumentException exception) {
            eventStore.markFailed(consumed, null, null, "MALFORMED_PAYLOAD");
            log.error("Rejected malformed user-created event");
            throw new IllegalArgumentException("Malformed user-created event", exception);
        }
        if (event == null || !validator.validate(event).isEmpty()) {
            eventStore.markFailed(consumed, event == null ? null : event.userId(),
                    event == null ? null : event.email(), "INVALID_EVENT");
            log.error("Rejected user-created event with invalid userId or email");
            throw new IllegalArgumentException("User-created event requires a positive userId and valid email");
        }
        try {
            consumed = eventStore.markSending(consumed, event.userId(), event.email());
            emailService.sendWelcomeEmail(event);
        } catch (MailException exception) {
            eventStore.markFailed(consumed, event.userId(), event.email(), "EMAIL_DELIVERY_FAILED");
            log.error("Failed registration email for event {}", consumed.id());
            throw exception;
        }
        eventStore.markSent(consumed, event.userId(), event.email());
        log.info("Sent registration email for userId {}", event.userId());
    }
}
