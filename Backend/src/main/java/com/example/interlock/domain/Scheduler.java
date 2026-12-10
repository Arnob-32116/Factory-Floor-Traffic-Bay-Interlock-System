package com.example.interlock.domain;

import java.util.Map;

public final class Scheduler {

    public Approach pickNext(Map<Approach, Integer> queues, Approach current) {
        Approach best = current;
        int bestScore = queues.get(current);
        for (Approach a : Approach.values()) {
            int score = queues.get(a);
            if (score > bestScore) {
                best = a;
                bestScore = score;
            }
        }
        return best;
    }
}