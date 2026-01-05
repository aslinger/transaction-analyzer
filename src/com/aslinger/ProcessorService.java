package com.staffprep;

import ai.onnxruntime.OnnxTensor;
import ai.onnxruntime.OrtEnvironment;
import ai.onnxruntime.OrtSession;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.util.concurrent.AtomicDouble;
import com.aslinger.model.Transaction;
import com.sun.net.httpserver.HttpServer;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import redis.clients.jedis.JedisPooled;

import java.net.InetSocketAddress;
import java.nio.FloatBuffer;
import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

public class ProcessorService {
    private static final String TOPIC = "transactions";
    private static final String DLQ_TOPIC = "transactions-dlq";
    private static final String GROUP_ID = "fraud-group-final-v6";
    private static final ObjectMapper mapper = new ObjectMapper();
    private static final JedisPooled redis = new JedisPooled("localhost", 6379);
    private static final AtomicBoolean running = new AtomicBoolean(true);

    private static OrtEnvironment env;
    private static OrtSession session;

    private static final AtomicDouble FRAUD_THRESHOLD = new AtomicDouble(8000.0);

    private static KafkaProducer<String, String> dlqProducer;

    private static final int CONCURRENCY_LEVEL = 20;
    private static final ExecutorService[] lanes = new ExecutorService[CONCURRENCY_LEVEL];
    private static final CircuitBreaker circuitBreaker = CircuitBreaker.ofDefaults("ai-model");

    static {
        for (int i = 0; i < CONCURRENCY_LEVEL; i++) {
            lanes[i] = Executors.newVirtualThreadPerTaskExecutor();
        }
    }

    public static void main(String[] args) throws Exception {
        initAI();
        setupControlPlane();
        setupDLQProducer();

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "500");

        try (var consumer = new KafkaConsumer<String, String>(props)) {
            consumer.subscribe(Collections.singletonList(TOPIC));

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                System.out.println("SIGTERM Received.");
                running.set(false);
                consumer.wakeup();
                dlqProducer.close();
            }));

            System.out.println("Processor (AI + DLQ + Control Plane) Started...");

            while (running.get()) {
                try {
                    var records = consumer.poll(Duration.ofMillis(100));
                    if (records.isEmpty()) continue;

                    var futures = new java.util.ArrayList<java.util.concurrent.Future<?>>();

                    for (var record : records) {
                        int laneIndex = Math.abs(record.key().hashCode() % CONCURRENCY_LEVEL);
                        futures.add(lanes[laneIndex].submit(() -> processRecord(record)));
                    }

                    for (var f : futures) {
                        try { f.get(); } catch (Exception e) { e.printStackTrace(); }
                    }
                    consumer.commitSync();

                } catch (Exception e) {
                    if (running.get()) e.printStackTrace();
                }
            }
        }
    }

    private static void processRecord(ConsumerRecord<String, String> record) {
        try {
            Transaction tx = mapper.readValue(record.value(), Transaction.class);
            String logPrefix = "[TraceID: " + tx.traceId() + "] ";

            if (tx.amount() > FRAUD_THRESHOLD.get()) {
                System.out.println(logPrefix + "MANUAL THRESHOLD FRAUD ($" + tx.amount() + ")");
            }

            boolean velocityFraud = checkVelocity(tx.userId(), tx.timestamp(), 10, 5);
            if (velocityFraud) {
                System.out.println(logPrefix + "VELOCITY FRAUD: " + tx.userId());
                return;
            }

            circuitBreaker.executeRunnable(() -> runRealAI(tx, logPrefix));

        } catch (Exception e) {
            System.err.println("Processing Failed. Sending to DLQ: " + e.getMessage());
            sendToDLQ(record, e.getMessage());
        }
    }

    private static void sendToDLQ(ConsumerRecord<String, String> record, String errorReason) {
        try {
            ProducerRecord<String, String> dlqRecord = new ProducerRecord<>(DLQ_TOPIC, record.key(), record.value());
            dlqRecord.headers().add("error", errorReason.getBytes());
            dlqProducer.send(dlqRecord);
        } catch (Exception e) {
            System.err.println("CRITICAL: DLQ Unreachable! " + e.getMessage());
        }
    }

    private static void setupDLQProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        dlqProducer = new KafkaProducer<>(props);
    }

    private static boolean checkVelocity(String userId, long nowMs, int windowSeconds, int limit) {
        String key = "velocity:" + userId;
        long windowStart = nowMs - (windowSeconds * 1000L);
        try (var pipeline = redis.pipelined()) {
            pipeline.zremrangeByScore(key, 0, windowStart);
            pipeline.zadd(key, (double) nowMs, String.valueOf(nowMs) + "-" + Math.random());
            pipeline.zcard(key);
            pipeline.expire(key, windowSeconds + 1);
            var results = pipeline.syncAndReturnAll();
            long count = (long) results.get(2);
            return count > limit;
        }
    }

    private static void initAI() throws Exception {
        env = OrtEnvironment.getEnvironment();
        session = env.createSession("fraud_model.onnx", new OrtSession.SessionOptions());
    }

    private static void runRealAI(Transaction tx, String logPrefix) {
        try {
            float amount = (float) tx.amount();
            float hour = (float) (tx.timestamp() % 24);
            float[] data = new float[]{ amount, hour };
            long[] shape = new long[]{ 1, 2 };
            OnnxTensor tensor = OnnxTensor.createTensor(env, FloatBuffer.wrap(data), shape);
            var result = session.run(Map.of("X", tensor));
            OnnxTensor output = (OnnxTensor) result.get(0);
            long[] labels = (long[]) output.getValue();

            if (labels[0] == 1) {
                System.out.println(logPrefix + "AI PREDICTION: FRAUD");
            }
            tensor.close();
            result.close();
        } catch (Exception e) {
            throw new RuntimeException("AI Failed", e);
        }
    }

    private static void setupControlPlane() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress(8081), 0);
        server.createContext("/health", (exchange) -> {
            String response = "OK";
            exchange.sendResponseHeaders(200, response.length());
            exchange.getResponseBody().write(response.getBytes());
            exchange.close();
        });
        server.createContext("/config", (exchange) -> {
            String query = exchange.getRequestURI().getQuery();
            String response = "Config Updated";
            if (query != null && query.contains("threshold=")) {
                try {
                    String val = query.split("threshold=")[1].split("&")[0];
                    FRAUD_THRESHOLD.set(Double.parseDouble(val));
                    System.out.println("CONTROL PLANE: Threshold updated to $" + val);
                } catch (Exception e) { response = "Invalid"; }
            }
            exchange.sendResponseHeaders(200, response.length());
            exchange.getResponseBody().write(response.getBytes());
            exchange.close();
        });
        server.start();
    }
}