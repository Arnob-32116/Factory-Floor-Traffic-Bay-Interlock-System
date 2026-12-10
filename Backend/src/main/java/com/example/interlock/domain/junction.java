package com.example.interlock.domain;

import java.time.Instant;
import java.util.Map;
import java.util.EnumMap;

public final class Junction {

    private final String id;
    private Phase phase;

    public Junction(String id, Approach initialApproach, Instant now) {
        this.id = id;
        this.phase = Phase.start(initialApproach, now);
    }

    public String id() {
        return id;
    }

    public Phase phase() {
        return phase;
    }


    public void advance(Instant now) {
        this.phase = phase.advance(now);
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