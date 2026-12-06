package com.eaa.notification_app.repository;

import com.eaa.notification_app.event.ConsumedEvent;
import org.springframework.data.mongodb.repository.MongoRepository;

public interface ConsumedEventRepository extends MongoRepository<ConsumedEvent, String> {
}
