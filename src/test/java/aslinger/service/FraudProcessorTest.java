package aslinger.service;

import aslinger.model.Transaction;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.util.concurrent.AtomicDouble;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import redis.clients.jedis.JedisPooled;
import redis.clients.jedis.Pipeline;

import java.util.Arrays;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class FraudProcessorTest {

    @Mock JedisPooled redis;
    @Mock Pipeline pipeline;
    @Mock AIService aiService;
    @Mock KafkaProducer<String, String> dlqProducer;

    private FraudProcessor processor;
    private final ObjectMapper mapper = new ObjectMapper();
    private final CircuitBreaker circuitBreaker = CircuitBreaker.ofDefaults("test-cb");

    @BeforeEach
    void setup() {
        // FIX: Removed the last argument "dlq-topic" to match the new Constructor
        processor = new FraudProcessor(
                redis, aiService, dlqProducer, circuitBreaker,
                new AtomicDouble(8000.0)
        );
    }

    @Test
    void testProcess_LegitTransaction() throws Exception {
        Transaction tx = new Transaction("t1", "id1", "u1", 100.0, System.currentTimeMillis());
        ConsumerRecord<String, String> record = new ConsumerRecord<>("topic", 0, 0, "u1", mapper.writeValueAsString(tx));

        when(redis.pipelined()).thenReturn(pipeline);
        when(pipeline.syncAndReturnAll()).thenReturn(Arrays.asList(0L, 1L, 1L, 1L));
        when(aiService.isFraud(any())).thenReturn(false);

        processor.process(record);

        verify(aiService).isFraud(any());
        verify(dlqProducer, never()).send(any());
    }

    @Test
    void testProcess_VelocityFraud_BlocksUser() throws Exception {
        Transaction tx = new Transaction("t1", "id1", "u1", 100.0, System.currentTimeMillis());
        ConsumerRecord<String, String> record = new ConsumerRecord<>("topic", 0, 0, "u1", mapper.writeValueAsString(tx));

        when(redis.pipelined()).thenReturn(pipeline);
        when(pipeline.syncAndReturnAll()).thenReturn(Arrays.asList(0L, 1L, 10L, 1L)); // Count > 5

        processor.process(record);

        verify(aiService, never()).isFraud(any());
    }

    @Test
    void testProcess_RedisFailure_SendsToDLQ() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("topic", 0, 0, "u1", "{}");
        when(redis.pipelined()).thenThrow(new RuntimeException("Redis Down"));

        processor.process(record);

        verify(dlqProducer).send(any(ProducerRecord.class));
    }
}