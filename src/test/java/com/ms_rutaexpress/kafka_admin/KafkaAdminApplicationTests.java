package com.ms_rutaexpress.kafka_admin;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = "app.kafka.write-enabled=false")
class KafkaAdminApplicationTests {

	@Test
	void contextLoads() {
	}
}