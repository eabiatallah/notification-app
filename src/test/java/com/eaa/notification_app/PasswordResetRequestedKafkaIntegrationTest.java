package com.eaa.notification_app;

import com.eaa.notification_app.config.KafkaConsumerConfig;
import com.eaa.notification_app.event.ConsumedEvent;
import com.eaa.notification_app.event.ConsumedEvent.DeliveryStatus;
import com.eaa.notification_app.repository.ConsumedEventRepository;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.mail.MailSendException;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSenderImpl;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SpringBootTest(properties = {
        "spring.mail.username=notifications@example.com"
})
@EmbeddedKafka(partitions = 2, topics = {
        KafkaConsumerConfig.PASSWORD_RESET_REQUESTED_TOPIC,
        KafkaConsumerConfig.PASSWORD_RESET_REQUESTED_DEAD_LETTER_TOPIC
}, bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@DirtiesContext
class PasswordResetRequestedKafkaIntegrationTest {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @MockitoBean
    private JavaMailSenderImpl mailSender;

    @MockitoBean
    private ConsumedEventRepository repository;

    @MockitoSpyBean
    private MongoTemplate mongoTemplate;

    @Test
    void consumesPasswordResetAndSkipsInvalidAndExhaustedMessages() throws Exception {
        Map<String, ConsumedEvent> events = new ConcurrentHashMap<>();
        when(repository.findById(anyString())).thenAnswer(call -> Optional.ofNullable(events.get(call.getArgument(0))));
        when(repository.save(any(ConsumedEvent.class))).thenAnswer(call -> {
            ConsumedEvent event = call.getArgument(0);
            events.put(event.id(), event);
            return event;
        });
        doAnswer(call -> {
            ConsumedEvent event = call.getArgument(0);
            events.put(event.id(), event);
            return event;
        }).when(mongoTemplate).insert(any(ConsumedEvent.class));

        var success = kafkaTemplate.send(KafkaConsumerConfig.PASSWORD_RESET_REQUESTED_TOPIC, 1, null,
                "{\"userId\":42,\"email\":\"registered@example.com\",\"rawToken\":\"raw-token-123\"}").get();
        verify(mailSender, timeout(20000)).send(argThat((SimpleMailMessage message) ->
                "registered@example.com".equals(message.getTo()[0])
                        && "notifications@example.com".equals(message.getFrom())
                        && message.getText().contains("raw-token-123")));

        String invalidPayload = "{\"userId\":43,\"email\":\"invalid\",\"rawToken\":\"t\"}";
        kafkaTemplate.send(KafkaConsumerConfig.PASSWORD_RESET_REQUESTED_TOPIC, 1, null, invalidPayload).get();
        assertEquals(DeliveryStatus.SENT,
                events.get("password-reset.requested:1:" + success.getRecordMetadata().offset()).status());
        verify(mailSender).send(any(SimpleMailMessage.class));
        // Invalid (non-retryable) events are never retried but are published to the dead-letter topic.
        Optional<ConsumedEvent> invalid = Optional.empty();
        for (int i = 0; i < 100; i++) {
            invalid = events.values().stream()
                    .filter(event -> invalidPayload.equals(event.payload()) && event.status() == DeliveryStatus.FAILED)
                    .findFirst();
            if (invalid.isPresent()) {
                break;
            }
            Thread.sleep(50);
        }
        assertEquals(DeliveryStatus.FAILED, invalid.orElseThrow().status());

        doThrow(new MailSendException("SMTP unavailable")).when(mailSender).send(any(SimpleMailMessage.class));
        String failedPayload = "{\"userId\":44,\"email\":\"retry@example.com\",\"rawToken\":\"t\"}";
        kafkaTemplate.send(KafkaConsumerConfig.PASSWORD_RESET_REQUESTED_TOPIC, 1, null, failedPayload).get();
        verify(mailSender, timeout(20000).times(4)).send(argThat((SimpleMailMessage message) ->
                "retry@example.com".equals(message.getTo()[0])));
        var failed = events.values().stream()
                .filter(event -> failedPayload.equals(event.payload())).findFirst().orElseThrow();
        assertEquals(DeliveryStatus.FAILED, failed.status());
        assertEquals(4, failed.attempts());
        assertEquals(3, events.size());
    }
}
