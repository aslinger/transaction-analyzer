package aslinger.model;

public record Transaction(
        String traceId,
        String id,
        String userId,
        double amount,
        long timestamp
) {
    public static Transaction random() {
        // Simple helper for tests
        return new Transaction("trace", "id", "user", 100.0, System.currentTimeMillis());
    }
}