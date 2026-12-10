package com.example.interlock.domain;

import java.util.EnumMap;
import java.util.Map;

public final class QueueState {

    private final Map<Approach, Integer> counts = new EnumMap<>(Approach.class);

    public QueueState() {
        for (Approach a : Approach.values()) {
            counts.put(a, 0);
        }
    }

    public void arrived(Approach approach) {
        counts.merge(approach, 1, Integer::sum);
    }

    public boolean cleared(Approach approach) {
        int current = counts.get(approach);
        if (current <= 0) {
            return false;
        }
        counts.put(approach, current - 1);
        return true;
    }

    /** Used by restore() and by the vehicle-table recount. Negative values are clamped. */
    public void set(Approach approach, int value) {
        counts.put(approach, Math.max(0, value));
    }

    public int get(Approach approach) {
        return counts.get(approach);
    }

    public Map<Approach, Integer> snapshot() {
        return new EnumMap<>(counts);
    }
}