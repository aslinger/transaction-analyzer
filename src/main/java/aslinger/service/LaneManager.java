package aslinger.service;

import java.util.concurrent.ExecutorService;

public class LaneManager {
    private final ExecutorService[] lanes;

    public LaneManager(ExecutorService[] lanes) {
        this.lanes = lanes;
    }

    public ExecutorService getLane(int index) {
        return lanes[index];
    }

    public int getLaneCount() {
        return lanes.length;
    }
}