package aslinger.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

@Component
public class StreamConsumer implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(StreamConsumer.class);
    private final FraudProcessor processor;
    private final LaneManager laneManager;
    private final AtomicBoolean running = new AtomicBoolean(true);

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id}")
    private String groupId;

    @Value("${app.topic.source}")
    private String sourceTopic;

    @Value("${spring.kafka.consumer.key-deserializer}")
    private String keyDeserializer;

    @Value("${spring.kafka.consumer.value-deserializer}")
    private String valueDeserializer;

    public StreamConsumer(FraudProcessor processor, LaneManager laneManager) {
        this.processor = processor;
        this.laneManager = laneManager;
    }

    @Override
    public void run(String... args) {
        new Thread(this::startPollingLoop).start();
    }

    private void startPollingLoop() {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrapServers);
        props.put("group.id", groupId);
        props.put("key.deserializer", keyDeserializer);
        props.put("value.deserializer", valueDeserializer);
        props.put("enable.auto.commit", "false");

        try (var consumer = new KafkaConsumer<String, String>(props)) {
            consumer.subscribe(Collections.singletonList(sourceTopic));
            log.info("🚀 StreamConsumer Started. Listening on: {}", sourceTopic);

            while (running.get()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<String, String> record : records) {
                    if (record.key() != null) {
                        int laneIndex = Math.abs(record.key().hashCode() % laneManager.getLaneCount());
                        laneManager.getLane(laneIndex).submit(() -> processor.process(record));
                    }
                }
                consumer.commitSync();
            }
        } catch (Exception e) {
            log.error("Kafka Consumer crashed", e);
        }
    }

    public void stop() {
        running.set(false);
    }
}