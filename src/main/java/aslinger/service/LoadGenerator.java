package aslinger.service;

import aslinger.model.Transaction;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Standalone Utility: Not a Spring Bean.
 * Instantiated manually by IngestionService for demo purposes.
 */
public class LoadGenerator implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(LoadGenerator.class);
    private final KafkaProducer<String, String> producer;
    private final String topic = "transactions"; // Hardcoded for Demo Simplicity
    private final ObjectMapper mapper = new ObjectMapper();
    private boolean keepRunning = true;

    public LoadGenerator(KafkaProducer<String, String> producer) {
        this.producer = producer;
    }

    public void stop() {
        this.keepRunning = false;
    }

    public void runOneIteration() {
        try {
            double chance = ThreadLocalRandom.current().nextDouble();

            if (chance > 0.998) {
                // SCENARIO 1: Velocity Attack (0.2%)
                String badActor = "USER-" + UUID.randomUUID().toString().substring(0, 5);
                log.info("⚠️ SIMULATING VELOCITY ATTACK: {}", badActor);
                for (int j = 0; j < 10; j++) {
                    send(new Transaction(UUID.randomUUID().toString(), UUID.randomUUID().toString(), badActor, 50.00, System.currentTimeMillis()));
                }
            } else if (chance > 0.995) {
                // SCENARIO 2: High Value Theft (0.3%)
                log.info("⚠️ SIMULATING HIGH-VALUE THEFT");
                send(new Transaction(UUID.randomUUID().toString(), UUID.randomUUID().toString(), "USER-" + UUID.randomUUID().toString().substring(0, 5), 9500.00, System.currentTimeMillis()));
            } else {
                // SCENARIO 3: Normal Traffic
                double amount = 10 + (490 * ThreadLocalRandom.current().nextDouble());
                send(new Transaction(UUID.randomUUID().toString(), UUID.randomUUID().toString(), "USER-" + UUID.randomUUID().toString().substring(0, 5), amount, System.currentTimeMillis()));
            }
        } catch (Exception e) {
            log.error("Generator Error", e);
        }
    }

    @Override
    public void run() {
        while (keepRunning) {
            runOneIteration();
            try {
                Thread.sleep(ThreadLocalRandom.current().nextInt(100, 500));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void send(Transaction tx) throws Exception {
        String json = mapper.writeValueAsString(tx);
        producer.send(new ProducerRecord<>(topic, tx.userId(), json));
    }
}