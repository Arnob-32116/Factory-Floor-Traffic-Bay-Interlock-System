package com.example.interlock.domain;

import java.time.Instant;
import java.util.EnumMap;
import java.util.Map;

public final class Junction {

    private final String id;
    private final TimingConfig timing;
    private final QueueState queues = new QueueState();
    private Phase phase;

    public Junction(String id, Approach initialApproach, TimingConfig timing, Instant now) {
        this.id = id;
        this.timing = timing;
        this.phase = Phase.start(initialApproach, now);
    }

    public String id() { return id; }
    public TimingConfig timing() { return timing; }
    public QueueState queues() { return queues; }
    public Phase phase() { return phase; }

    public void advance(Instant now, Approach nextGreen) {
        this.phase = phase.advance(now, nextGreen);
    }

    public SignalState signalFor(Approach approach) {
        if (approach != phase.approach()) {
            return SignalState.RED;
        }
        return switch (phase.step()) {
            case GREEN -> SignalState.GREEN;
            case YELLOW -> SignalState.YELLOW;
            case ALL_RED -> SignalState.RED;
        };
    }

    public Map<Approach, SignalState> signals() {
        Map<Approach, SignalState> result = new EnumMap<>(Approach.class);
        for (Approach a : Approach.values()) {
            result.put(a, signalFor(a));
        }
        return result;
    }
}