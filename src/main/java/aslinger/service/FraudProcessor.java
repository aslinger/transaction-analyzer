package aslinger.service;

import aslinger.model.Transaction;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.util.concurrent.AtomicDouble;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import redis.clients.jedis.JedisPooled;
import redis.clients.jedis.Pipeline;

import java.util.List;

@Service
public class FraudProcessor {

    private static final Logger log = LoggerFactory.getLogger(FraudProcessor.class);
    private final JedisPooled redis;
    private final AIService aiService;
    private final KafkaProducer<String, String> dlqProducer;
    private final CircuitBreaker circuitBreaker;
    private final AtomicDouble fraudThreshold;
    private final ObjectMapper mapper = new ObjectMapper();

    @Value("${app.topic.dlq}")
    private String dlqTopic;

    public FraudProcessor(JedisPooled redis,
                          AIService aiService,
                          KafkaProducer<String, String> dlqProducer,
                          CircuitBreaker circuitBreaker,
                          AtomicDouble fraudThreshold) {
        this.redis = redis;
        this.aiService = aiService;
        this.dlqProducer = dlqProducer;
        this.circuitBreaker = circuitBreaker;
        this.fraudThreshold = fraudThreshold;
    }

    public void process(ConsumerRecord<String, String> record) {
        try {
            Transaction tx = mapper.readValue(record.value(), Transaction.class);
            String traceId = tx.traceId();

            // 1. Dynamic Threshold Check
            if (tx.amount() > fraudThreshold.get()) {
                log.warn("[{}] 🚨 MANUAL THRESHOLD FRAUD ($ > $)", traceId, tx.amount(), fraudThreshold.get());
            }

            // 2. Velocity Check (Redis)
            if (checkVelocity(tx.userId(), tx.timestamp())) {
                log.warn("[{}] 🚨 VELOCITY FRAUD (User: {})", traceId, tx.userId());
                return; // Stop processing
            }

            // 3. AI Inference
            circuitBreaker.executeRunnable(() -> {
                boolean isFraud = aiService.isFraud(tx);
                if (isFraud && tx.amount() > 1000) {
                    log.warn("[{}] 🤖 AI MODEL FRAUD DETECTED ($)", traceId, tx.amount());
                }
            });

        } catch (Exception e) {
            log.error("Error processing record: {}", e.getMessage());
            sendToDLQ(record, e.getMessage());
        }
    }

    private boolean checkVelocity(String userId, long nowMs) {
        String key = "velocity:" + userId;
        try (Pipeline p = redis.pipelined()) {
            p.zremrangeByScore(key, 0, nowMs - 10000); // 10s Window
            p.zadd(key, (double) nowMs, nowMs + "-" + Math.random());
            p.zcard(key);
            p.expire(key, 11);
            List<Object> results = p.syncAndReturnAll();
            // Limit: 10 transactions per 10 seconds
            return (long) results.get(2) > 10;
        }
    }

    private void sendToDLQ(ConsumerRecord<String, String> record, String error) {
        ProducerRecord<String, String> r = new ProducerRecord<>(dlqTopic, record.key(), record.value());
        r.headers().add("error", error.getBytes());
        dlqProducer.send(r);
    }
}