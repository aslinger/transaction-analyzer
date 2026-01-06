package aslinger;

import static org.assertj.core.api.Assertions.assertThat;

import aslinger.controller.ControlPlaneController;
import aslinger.service.AIService;
import aslinger.service.StreamConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import redis.clients.jedis.JedisPooled;

@SpringBootTest
class TransactionAnalyzerApplicationTest {

    @Autowired
    private ControlPlaneController controller;

    @MockBean private JedisPooled redis;
    @MockBean private AIService aiService;
    @MockBean private KafkaProducer<String, String> dlqProducer;
    @MockBean private StreamConsumer streamConsumer;

    @Test
    void contextLoads() {
        assertThat(controller).isNotNull();
    }
}