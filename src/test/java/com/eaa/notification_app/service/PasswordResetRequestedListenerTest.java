package com.eaa.notification_app.service;

import com.eaa.notification_app.event.PasswordResetRequestedEvent;
import com.eaa.notification_app.event.ConsumedEvent;
import com.eaa.notification_app.event.ConsumedEvent.DeliveryStatus;
import com.eaa.notification_app.repository.ConsumedEventRepository;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import jakarta.validation.Validation;
import jakarta.validation.ValidatorFactory;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.mail.MailSendException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.mongodb.core.MongoTemplate;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.inOrder;

class PasswordResetRequestedListenerTest {

    private static final ValidatorFactory validatorFactory = Validation.buildDefaultValidatorFactory();
    private final PasswordResetEmailService emailService = mock(PasswordResetEmailService.class);
    private final ConsumedEventRepository repository = mock(ConsumedEventRepository.class);
    private final MongoTemplate mongoTemplate = mock(MongoTemplate.class);
    private final Map<String, ConsumedEvent> events = new HashMap<>();
    private final PasswordResetRequestedListener listener = new PasswordResetRequestedListener(
            JsonMapper.builder().build(), validatorFactory.getValidator(), emailService,
            new ConsumedEventStore(repository, mongoTemplate));

    @BeforeEach
    void configureRepository() {
        when(repository.findById(anyString())).thenAnswer(call -> Optional.ofNullable(events.get(call.getArgument(0))));
        when(repository.save(any(ConsumedEvent.class))).thenAnswer(call -> {
            ConsumedEvent event = call.getArgument(0);
            events.put(event.id(), event);
            return event;
        });
        when(mongoTemplate.insert(any(ConsumedEvent.class))).thenAnswer(call -> {
            ConsumedEvent event = call.getArgument(0);
            if (events.containsKey(event.id())) {
                throw new DuplicateKeyException("Duplicate id " + event.id());
            }
            events.put(event.id(), event);
            return event;
        });
    }

    private ConsumerRecord<String, String> record(String payload) {
        return new ConsumerRecord<>("password-reset.requested", 0, 10L, null, payload);
    }

    @AfterAll
    static void closeValidatorFactory() {
        validatorFactory.close();
    }

    @Test
    void sendsEmailForProducerPayloadWithoutTypeHeaders() {
        listener.onPasswordResetRequested(record(
                "{\"userId\":42,\"email\":\"registered@example.com\",\"rawToken\":\"raw-token-123\"}"));

        verify(emailService).sendPasswordResetEmail(
                new PasswordResetRequestedEvent(42L, "registered@example.com", "raw-token-123"));
        assertEquals(DeliveryStatus.SENT, events.get("password-reset.requested:0:10").status());
        assertEquals(42L, events.get("password-reset.requested:0:10").userId());
        var ordered = inOrder(repository, mongoTemplate, emailService);
        ordered.verify(repository).findById("password-reset.requested:0:10");
        ordered.verify(mongoTemplate).insert(argThat((ConsumedEvent event) -> event.status() == DeliveryStatus.PENDING));
        ordered.verify(repository).save(argThat(event -> event.status() == DeliveryStatus.SENDING));
        ordered.verify(emailService).sendPasswordResetEmail(
                new PasswordResetRequestedEvent(42L, "registered@example.com", "raw-token-123"));
        ordered.verify(repository).save(argThat(event -> event.status() == DeliveryStatus.SENT));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "not-json", "null", "{}", "{\"userId\":1,\"rawToken\":\"t\"}",
            "{\"email\":\"user@example.com\",\"rawToken\":\"t\"}",
            "{\"userId\":0,\"email\":\"user@example.com\",\"rawToken\":\"t\"}",
            "{\"userId\":1,\"email\":\"\",\"rawToken\":\"t\"}",
            "{\"userId\":1,\"email\":\"not-an-email\",\"rawToken\":\"t\"}",
            "{\"userId\":1,\"email\":\"user@example.com\",\"rawToken\":\"\"}"
    })
    void rejectsInvalidEventsBeforeSendingEmail(String payload) {
        assertThrows(IllegalArgumentException.class, () -> listener.onPasswordResetRequested(record(payload)));

        verifyNoInteractions(emailService);
        assertEquals(payload, events.get("password-reset.requested:0:10").payload());
        assertEquals(DeliveryStatus.FAILED, events.get("password-reset.requested:0:10").status());
    }

    @Test
    void propagatesSmtpFailureForKafkaRetry() {
        var event = new PasswordResetRequestedEvent(42L, "registered@example.com", "raw-token-123");
        doThrow(new MailSendException("SMTP unavailable")).when(emailService).sendPasswordResetEmail(event);

        assertThrows(MailSendException.class, () -> listener.onPasswordResetRequested(record(
                "{\"userId\":42,\"email\":\"registered@example.com\",\"rawToken\":\"raw-token-123\"}")));
        assertEquals(DeliveryStatus.FAILED, events.get("password-reset.requested:0:10").status());
        assertEquals("EMAIL_DELIVERY_FAILED", events.get("password-reset.requested:0:10").failureCode());
    }

    @Test
    void skipsAlreadySentRecordOnRedelivery() {
        var record = record("{\"userId\":42,\"email\":\"registered@example.com\",\"rawToken\":\"raw-token-123\"}");
        listener.onPasswordResetRequested(record);
        listener.onPasswordResetRequested(record);

        verify(emailService).sendPasswordResetEmail(
                new PasswordResetRequestedEvent(42L, "registered@example.com", "raw-token-123"));
        assertEquals(1, events.size());
        assertEquals(1, events.get("password-reset.requested:0:10").attempts());
    }

    @Test
    void doesNotSendEmailWhenPersistenceFails() {
        when(repository.save(any(ConsumedEvent.class)))
                .thenThrow(new DataAccessResourceFailureException("Mongo unavailable"));

        assertThrows(DataAccessResourceFailureException.class, () -> listener.onPasswordResetRequested(record(
                "{\"userId\":42,\"email\":\"registered@example.com\",\"rawToken\":\"raw-token-123\"}")));
        verifyNoInteractions(emailService);
    }
}
