package aslinger.service;

import org.junit.jupiter.api.Test;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.*;

class LaneManagerTest {

    @Test
    void testLaneManagement() {
        // Setup
        int count = 5;
        ExecutorService[] executors = new ExecutorService[count];
        for(int i=0; i<count; i++) executors[i] = Executors.newSingleThreadExecutor();

        // Test
        LaneManager manager = new LaneManager(executors);

        // Verify
        assertEquals(count, manager.getLaneCount());
        assertNotNull(manager.getLane(0));
        assertNotNull(manager.getLane(4));
        
        // Cleanup
        for(ExecutorService es : executors) es.shutdown();
    }
}