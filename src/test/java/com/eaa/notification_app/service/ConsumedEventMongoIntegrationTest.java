package com.eaa.notification_app.service;

import com.eaa.notification_app.event.ConsumedEvent;
import com.eaa.notification_app.event.ConsumedEvent.DeliveryStatus;
import com.eaa.notification_app.event.UserCreatedEvent;
import com.eaa.notification_app.repository.ConsumedEventRepository;
import com.mongodb.client.MongoClients;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.repository.support.MongoRepositoryFactory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

@EnabledIfEnvironmentVariable(named = "MONGODB_TEST_URI", matches = ".+")
class ConsumedEventMongoIntegrationTest {

    @Test
    void persistsPayloadStatusAndRetriesInMongo() {
        String database = "notification_test_" + UUID.randomUUID().toString().replace("-", "");
        try (var client = MongoClients.create(System.getenv("MONGODB_TEST_URI"))) {
            var template = new MongoTemplate(client, database);
            try {
                var repository = new MongoRepositoryFactory(template).getRepository(ConsumedEventRepository.class);
                var store = new ConsumedEventStore(repository, template);
                var record = new ConsumerRecord<String, String>("user.created", 0, 10L, null,
                        "{\"userId\":42,\"email\":\"registered@example.com\"}");
                var user = new UserCreatedEvent(42L, "registered@example.com");
                var pending = store.beginAttempt(record);
                assertEquals(DeliveryStatus.PENDING, template.findById(pending.id(), ConsumedEvent.class).status());
                store.markFailed(pending, user.userId(), user.email(), "EMAIL_DELIVERY_FAILED");
                var failed = template.findById(pending.id(), ConsumedEvent.class);
                assertEquals(DeliveryStatus.FAILED, failed.status());
                assertEquals("EMAIL_DELIVERY_FAILED", failed.failureCode());

                var retry = store.beginAttempt(record);
                assertEquals(2, retry.attempts());
                assertEquals(pending.receivedAt().toEpochMilli(), retry.receivedAt().toEpochMilli());
                store.markSent(retry, user.userId(), user.email());
                var sent = template.findById(pending.id(), ConsumedEvent.class);
                assertEquals(DeliveryStatus.SENT, sent.status());
                assertEquals(record.value(), sent.payload());
                assertEquals(user.email(), sent.email());
                assertNotNull(sent.updatedAt());
                assertEquals(DeliveryStatus.SENT, store.beginAttempt(record).status());

                var invalid = store.beginAttempt(new ConsumerRecord<String, String>(
                        "user.created", 0, 11L, null, "not-json"));
                store.markFailed(invalid, null, null, "MALFORMED_PAYLOAD");
                assertEquals("not-json", template.findById(invalid.id(), ConsumedEvent.class).payload());
                assertEquals(2, repository.count());
            } finally {
                client.getDatabase(database).drop();
            }
        }
    }
}
