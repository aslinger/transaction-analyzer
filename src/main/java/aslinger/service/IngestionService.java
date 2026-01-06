package aslinger.service;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.concurrent.Executors;

public class IngestionService {

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.LINGER_MS_CONFIG, "20");

        try (var producer = new KafkaProducer<String, String>(props);
             var executor = Executors.newVirtualThreadPerTaskExecutor()) {

            System.out.println("🚀 Ingestion Service Started...");

            for (int i = 0; i < 50; i++) {
                // FIX: Removed the second argument (TOPIC)
                // The topic is now hardcoded inside LoadGenerator
                executor.submit(new LoadGenerator(producer));
            }

            // Keep the app alive
            Thread.sleep(Long.MAX_VALUE);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}