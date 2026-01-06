package aslinger;

import aslinger.controller.ControlPlaneController;
import aslinger.service.AIService;
import aslinger.service.StreamConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import redis.clients.jedis.JedisPooled;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
class TransactionAnalyzerApplicationTest {

    @Autowired
    private ControlPlaneController controller;

    // --- MOCKS ---
    // These replace the real beans in AppConfig so we don't need real connections
    @MockBean private JedisPooled redis;
    @MockBean private AIService aiService;

    // NEW: Mock the Producer so we don't try to connect to Kafka
    @MockBean private KafkaProducer<String, String> dlqProducer;

    // NEW: Mock the Consumer Component so the polling loop doesn't start
    @MockBean private StreamConsumer streamConsumer;

    @Test
    void contextLoads() {
        // If the context loads successfully, it means all our Wiring/Injection is correct.
        assertThat(controller).isNotNull();
    }
}