package aslinger.model;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class TransactionTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void testSerialization() throws Exception {
        Transaction tx = new Transaction("trace-123", "tx-999", "user-a", 500.0, 1700000000000L);

        String json = mapper.writeValueAsString(tx);
        Transaction deserialized = mapper.readValue(json, Transaction.class);

        assertEquals(tx.transactionId(), deserialized.transactionId());
        assertEquals(tx.amount(), deserialized.amount());
        assertEquals(tx.traceId(), deserialized.traceId());
    }

    @Test
    void testRandomFactory() {
        Transaction tx = Transaction.random();

        assertNotNull(tx.traceId());
        assertNotNull(tx.transactionId());
        assertTrue(tx.userId().startsWith("USER-"));
        assertTrue(tx.amount() >= 0);
    }
}