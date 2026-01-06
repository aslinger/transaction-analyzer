package aslinger.config;

import aslinger.service.AIService;
import aslinger.service.LaneManager;
import aslinger.service.OnnxAIService;
import com.google.common.util.concurrent.AtomicDouble;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import redis.clients.jedis.JedisPooled;

import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Configuration
public class AppConfig {

    private static final Logger log = LoggerFactory.getLogger(AppConfig.class);

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${app.fraud.default-threshold}")
    private double defaultThreshold;

    @Value("${app.fraud.model-path}")
    private String modelPath;

    @Bean
    public AtomicDouble fraudThreshold() {
        return new AtomicDouble(defaultThreshold);
    }

    @Bean
    public JedisPooled redis() {
        // In a real app, hostname would be in application.yml
        return new JedisPooled("localhost", 6379);
    }

    @Bean
    public AIService aiService() {
        try {
            return new OnnxAIService(modelPath);
        } catch (Exception e) {
            log.error("Failed to load ONNX model. Defaulting to safe mode.", e);
            throw new RuntimeException(e);
        }
    }

    @Bean
    public CircuitBreaker circuitBreaker() {
        return CircuitBreaker.ofDefaults("ai-model");
    }

    @Bean
    public KafkaProducer<String, String> kafkaProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        return new KafkaProducer<>(props);
    }

    @Bean
    public LaneManager laneManager() {
        int concurrency = 20;
        ExecutorService[] lanes = new ExecutorService[concurrency];
        for (int i = 0; i < concurrency; i++) {
            lanes[i] = Executors.newVirtualThreadPerTaskExecutor();
        }
        return new LaneManager(lanes);
    }
}