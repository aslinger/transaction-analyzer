package com.aslinger.model;

import java.util.UUID;

public record Transaction(
        String traceId,       // NEW: For Distributed Tracing
        String transactionId,
        String userId,
        double amount,
        long timestamp
) {
    public static Transaction random() {
        return new Transaction(
                UUID.randomUUID().toString(), // Generate Trace ID at source
                UUID.randomUUID().toString(),
                "USER-" + (int)(Math.random() * 100), // Smaller user pool to trigger velocity checks
                Math.random() * 100, // Smaller amounts (velocity attack)
                System.currentTimeMillis()
        );
    }
}