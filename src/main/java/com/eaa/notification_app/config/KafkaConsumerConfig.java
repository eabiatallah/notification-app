package com.eaa.notification_app.config;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder;
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataAccessException;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.mail.MailAuthenticationException;
import org.springframework.mail.MailParseException;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;

@Slf4j
@Configuration
public class KafkaConsumerConfig {

    public static final String USER_CREATED_TOPIC = "user.created";

    // DeadLetterPublishingRecoverer's default destination resolver appends "-dlt" to the original topic.
    public static final String USER_CREATED_DEAD_LETTER_TOPIC = USER_CREATED_TOPIC + "-dlt";

    // Must match Authorization-Server's KafkaTopicConfig.PASSWORD_RESET_REQUESTED_TOPIC.
    public static final String PASSWORD_RESET_REQUESTED_TOPIC = "password-reset.requested";

    public static final String PASSWORD_RESET_REQUESTED_DEAD_LETTER_TOPIC =
            PASSWORD_RESET_REQUESTED_TOPIC + "-dlt";

    // Single partition is deliberate for per-key ordering; raise concurrency below too if you ever raise this.
    @Bean
    public NewTopic userCreatedTopic() {
        return TopicBuilder.name(USER_CREATED_TOPIC).partitions(1).build();
    }

    // Ensures the dead-letter topic exists on startup so exhausted/non-retryable events have somewhere to land.
    @Bean
    public NewTopic userCreatedDeadLetterTopic() {
        return TopicBuilder.name(USER_CREATED_DEAD_LETTER_TOPIC).partitions(1).build();
    }

    @Bean
    public NewTopic passwordResetRequestedTopic() {
        return TopicBuilder.name(PASSWORD_RESET_REQUESTED_TOPIC).partitions(1).build();
    }

    @Bean
    public NewTopic passwordResetRequestedDeadLetterTopic() {
        return TopicBuilder.name(PASSWORD_RESET_REQUESTED_DEAD_LETTER_TOPIC).partitions(1).build();
    }

    // Builds the consumer factory with manual offset commits and plain String (de)serialization.
    @Bean
    public ConsumerFactory<Object, Object> kafkaConsumerFactory(KafkaProperties kafkaProperties,
                                                                KafkaConnectionDetails connectionDetails) {
        var properties = new HashMap<>(KafkaConfigBuilder.of(kafkaProperties).consumer()
                .withConnectionDetails(connectionDetails).build());
        properties.putIfAbsent(ConsumerConfig.GROUP_ID_CONFIG, "notification-app");
        properties.putIfAbsent(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.putIfAbsent(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        // Plain String (de)serialization is deliberate: it can't fail at the Kafka-client level (no poison-pill container death); the listener parses/validates the payload manually instead.
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return new DefaultKafkaConsumerFactory<>(properties);
    }

    // Wires the consumer factory and error handler into the @KafkaListener container, committing per record.
    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object, Object> kafkaListenerContainerFactory(
            ConsumerFactory<Object, Object> consumerFactory, DefaultErrorHandler kafkaErrorHandler,
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer) {
        var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
        configurer.configure(factory, consumerFactory);
        factory.setBatchListener(false);
        factory.setCommonErrorHandler(kafkaErrorHandler);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        // Concurrency pinned to 1 to match the topic's single partition and preserve per-key ordering.
        factory.setConcurrency(1);
        return factory;
    }

    // Retries up to 3 times; retains Mongo failures for redelivery, else publishes exhausted/non-retryable events to the DLT.
    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> kafkaTemplate) {
        var deadLetterRecoverer = new DeadLetterPublishingRecoverer(kafkaTemplate);
        var errorHandler = new DefaultErrorHandler((record, exception) -> {
            // Never acknowledge an event that could not be persisted.
            for (Throwable cause = exception; cause != null; cause = cause.getCause()) {
                if (cause instanceof DataAccessException) {
                    throw new IllegalStateException("MongoDB persistence failed; retaining Kafka event", exception);
                }
            }
            log.error("Giving up on event after exhausting retries; publishing to {}-dlt: {}",
                    record.topic(), record, exception);
            deadLetterRecoverer.accept(record, exception);
        }, new FixedBackOff(5000L, 3L));
        // Permanent mail failures (bad credentials, unparsable address) should not burn retries.
        errorHandler.addNotRetryableExceptions(IllegalArgumentException.class,
                MailAuthenticationException.class, MailParseException.class);
        return errorHandler;
    }
}
