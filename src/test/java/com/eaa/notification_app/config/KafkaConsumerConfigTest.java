package com.eaa.notification_app.config;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.SendResult;
import org.springframework.util.backoff.FixedBackOff;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class KafkaConsumerConfigTest {

    @Test
    void preservesOverridesAndEnforcesDeliveryRequirements() {
        var properties = new KafkaProperties();
        properties.setBootstrapServers(List.of("broker.example:9093"));
        properties.getSecurity().setProtocol("SASL_SSL");
        properties.getProperties().put("sasl.mechanism", "PLAIN");
        properties.getConsumer().setGroupId("production-notifications");
        properties.getConsumer().setAutoOffsetReset("latest");
        properties.getConsumer().setMaxPollRecords(5);
        properties.getConsumer().setEnableAutoCommit(true);

        var config = new KafkaConsumerConfig();
        var consumer = config.kafkaConsumerFactory(properties, properties::getBootstrapServers).getConfigurationProperties();

        assertEquals(List.of("broker.example:9093"), consumer.get("bootstrap.servers"));
        assertEquals("SASL_SSL", consumer.get("security.protocol"));
        assertEquals("PLAIN", consumer.get("sasl.mechanism"));
        assertEquals("production-notifications", consumer.get(ConsumerConfig.GROUP_ID_CONFIG));
        assertEquals("latest", consumer.get(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG));
        assertEquals(5, consumer.get(ConsumerConfig.MAX_POLL_RECORDS_CONFIG));
        assertEquals(false, consumer.get(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG));
        assertEquals(StringDeserializer.class, consumer.get(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG));
    }

    @Test
    void suppliesConservativeConsumerDefaults() {
        var properties = new KafkaProperties();
        var consumer = new KafkaConsumerConfig().kafkaConsumerFactory(properties, properties::getBootstrapServers)
                .getConfigurationProperties();
        assertEquals("notification-app", consumer.get(ConsumerConfig.GROUP_ID_CONFIG));
        assertEquals("earliest", consumer.get(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG));
        assertEquals(1, consumer.get(ConsumerConfig.MAX_POLL_RECORDS_CONFIG));
    }

    @Test
    void doesNotRecoverOrAcknowledgeMongoFailure() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
        var handler = new KafkaConsumerConfig().kafkaErrorHandler(kafkaTemplate);
        handler.setBackOffFunction((record, exception) -> new FixedBackOff(0L, 0L));
        Consumer<?, ?> consumer = mock(Consumer.class);
        var container = mock(MessageListenerContainer.class);
        clearInvocations(container);
        var failure = new IllegalStateException("Listener failed",
                new DataAccessResourceFailureException("Mongo unavailable"));

        assertFalse(handler.handleOne(failure,
                new ConsumerRecord<>("user.created", 0, 1L, null, "payload"), consumer, container));
        verifyNoInteractions(consumer);
        verify(kafkaTemplate, never()).send(any(ProducerRecord.class));
    }

    @Test
    void publishesExhaustedNonMongoFailureToDeadLetterTopic() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
        @SuppressWarnings("unchecked")
        SendResult<String, String> sendResult = mock(SendResult.class);
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture((SendResult) sendResult));
        var handler = new KafkaConsumerConfig().kafkaErrorHandler(kafkaTemplate);
        handler.setBackOffFunction((record, exception) -> new FixedBackOff(0L, 0L));
        Consumer<?, ?> consumer = mock(Consumer.class);
        var container = mock(MessageListenerContainer.class);
        var record = new ConsumerRecord<>("user.created", 0, 1L, "key", "payload");

        assertTrue(handler.handleOne(new IllegalArgumentException("Malformed user-created event"),
                record, consumer, container));

        verify(kafkaTemplate).send(argThat((ProducerRecord<String, String> dlt) ->
                KafkaConsumerConfig.USER_CREATED_DEAD_LETTER_TOPIC.equals(dlt.topic())
                        && "payload".equals(dlt.value())));
    }
}
