package com.eaa.notification_app.service;

import com.eaa.notification_app.config.KafkaConsumerConfig;
import com.eaa.notification_app.event.ConsumedEvent.DeliveryStatus;
import com.eaa.notification_app.event.PasswordResetRequestedEvent;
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
public class PasswordResetRequestedListener {

    private final JsonMapper jsonMapper;
    private final Validator validator;
    private final PasswordResetEmailService emailService;
    private final ConsumedEventStore eventStore;

    public PasswordResetRequestedListener(JsonMapper jsonMapper, Validator validator,
                               PasswordResetEmailService emailService, ConsumedEventStore eventStore) {
        this.jsonMapper = jsonMapper;
        this.validator = validator;
        this.emailService = emailService;
        this.eventStore = eventStore;
    }

    @KafkaListener(topics = KafkaConsumerConfig.PASSWORD_RESET_REQUESTED_TOPIC)
    public void onPasswordResetRequested(ConsumerRecord<String, String> record) {
        var consumed = eventStore.beginAttempt(record);
        if (consumed.status() == DeliveryStatus.SENT) {
            log.info("Skipping already delivered event {}", consumed.id());
            return;
        }
        PasswordResetRequestedEvent event;
        try {
            event = jsonMapper.readValue(record.value(), PasswordResetRequestedEvent.class);
        } catch (JacksonException | IllegalArgumentException exception) {
            eventStore.markFailed(consumed, null, null, "MALFORMED_PAYLOAD");
            log.error("Rejected malformed password-reset-requested event");
            throw new IllegalArgumentException("Malformed password-reset-requested event", exception);
        }
        if (event == null || !validator.validate(event).isEmpty()) {
            eventStore.markFailed(consumed, event == null ? null : event.userId(),
                    event == null ? null : event.email(), "INVALID_EVENT");
            log.error("Rejected password-reset-requested event with invalid userId, email or token");
            throw new IllegalArgumentException(
                    "Password-reset-requested event requires a positive userId, valid email and a token");
        }
        try {
            consumed = eventStore.markSending(consumed, event.userId(), event.email());
            emailService.sendPasswordResetEmail(event);
        } catch (MailException exception) {
            eventStore.markFailed(consumed, event.userId(), event.email(), "EMAIL_DELIVERY_FAILED");
            log.error("Failed password-reset email for event {}", consumed.id());
            throw exception;
        }
        eventStore.markSent(consumed, event.userId(), event.email());
        log.info("Sent password-reset email for userId {}", event.userId());
    }
}
