package aslinger.service;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class LoadGeneratorTest {

    @Mock KafkaProducer<String, String> producer;

    @Test
    void testRunOneIteration_SendsData() {
        // FIX: No string argument
        LoadGenerator generator = new LoadGenerator(producer);

        // Loop to hit the 5% attack chance
        for(int i=0; i<1000; i++) {
            generator.runOneIteration();
        }

        ArgumentCaptor<ProducerRecord<String, String>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(producer, atLeast(1)).send(captor.capture());

        assertTrue(captor.getValue().value().contains("userId"));
    }

    @Test
    void testRunLoop_CanBeStopped() {
        LoadGenerator generator = new LoadGenerator(producer);
        Thread t = new Thread(generator);
        t.start();

        try { Thread.sleep(50); } catch (InterruptedException e) {}
        generator.stop();

        assertTimeoutPreemptively(Duration.ofSeconds(1), () -> t.join());
    }

    @Test
    void testProducerFailure_DoesNotCrash() {
        LoadGenerator generator = new LoadGenerator(producer);
        when(producer.send(any())).thenThrow(new RuntimeException("Kafka Down"));

        assertDoesNotThrow(() -> generator.runOneIteration());
    }
}