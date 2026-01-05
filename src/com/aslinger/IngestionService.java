package com.staffprep;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.aslinger.model.Transaction;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class IngestionService {
    private static final String TOPIC = "transactions";
    private static final ObjectMapper mapper = new ObjectMapper();
    private static final AtomicBoolean running = new AtomicBoolean(true);

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        props.put(ProducerConfig.LINGER_MS_CONFIG, "20");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, Integer.toString(32 * 1024));
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");

        try (var producer = new KafkaProducer<String, String>(props);
             var executor = Executors.newVirtualThreadPerTaskExecutor()) {

            System.out.println("Ingestion Service Started (TraceID + Attack Simulator Mode)...");

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                System.out.println("Stopping Ingestion...");
                running.set(false);
                producer.flush();
            }));

            for (int i = 0; i < 50; i++) {
                executor.submit(() -> {
                    while (running.get()) {
                        try {
                            Transaction tx = Transaction.random();
                            sendTransaction(producer, tx);

                            if (Math.random() > 0.9995) {
                                String badActor = "USER-666";
                                System.out.println("Launching Velocity Attack for " + badActor);

                                for (int j = 0; j < 10; j++) {
                                    Transaction attackTx = new Transaction(
                                            UUID.randomUUID().toString(),
                                            UUID.randomUUID().toString(),
                                            badActor,
                                            1.00,
                                            System.currentTimeMillis()
                                    );
                                    sendTransaction(producer, attackTx);
                                }
                            }

                            TimeUnit.MILLISECONDS.sleep((long) (Math.random() * 200));

                        } catch (Exception e) {
                            e.printStackTrace();
                        }
                    }
                });
            }

            while (running.get()) {
                Thread.sleep(1000);
            }

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void sendTransaction(KafkaProducer<String, String> producer, Transaction tx) throws Exception {
        String json = mapper.writeValueAsString(tx);
        producer.send(new ProducerRecord<>(TOPIC, tx.userId(), json));
    }
}