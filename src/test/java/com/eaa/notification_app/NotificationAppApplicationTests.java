package com.eaa.notification_app;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.MongoTemplate;

import static org.junit.jupiter.api.Assertions.assertEquals;

@SpringBootTest(properties = {
		"spring.mail.username=notifications@example.com",
		"spring.mail.password=test",
		"spring.mongodb.uri=mongodb://localhost:27017/notification_config_test",
		"spring.kafka.listener.auto-startup=false",
		"spring.kafka.admin.auto-create=false"
})
class NotificationAppApplicationTests {

	@Autowired
	private MongoTemplate mongoTemplate;

	@Test
	void contextLoads() {
		assertEquals("notification_config_test", mongoTemplate.getDb().getName());
	}

}
