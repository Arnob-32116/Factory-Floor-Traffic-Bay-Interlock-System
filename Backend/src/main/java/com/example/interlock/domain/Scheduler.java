package com.example.interlock.domain;

import java.util.Map;

/**
 * score = 2.0*queueSize + priorityWeight + 0.1*waitSeconds + starvationBoost
 * starvationBoost = 1000 once waitSeconds > 60 and the approach has vehicles waiting.
 * Weights are tunable; see README.
 */
public final class Scheduler {

    public static final double QUEUE_WEIGHT = 2.0;
    public static final double WAIT_WEIGHT = 0.1;
    public static final long STARVATION_THRESHOLD_SECONDS = 60;
    public static final double STARVATION_BOOST = 1000.0;

    public double score(int queueSize, int priorityWeight, long waitSeconds) {
        double s = QUEUE_WEIGHT * Math.max(0, queueSize)
                + priorityWeight
                + WAIT_WEIGHT * Math.max(0, waitSeconds);
        if (waitSeconds > STARVATION_THRESHOLD_SECONDS && queueSize > 0) {
            s += STARVATION_BOOST;
        }
        return s;
    }

    /** Picks the highest-scoring approach other than current. Returns current if it still wins. */
    public Approach pickNext(Map<Approach, Integer> queues,
                             Map<Approach, Integer> priorityWeights,
                             Map<Approach, Long> waitSeconds,
                             Approach current) {
        Approach best = current;
        double bestScore = score(queueOf(queues, current), priorityOf(priorityWeights, current), waitOf(waitSeconds, current));
        for (Approach a : Approach.values()) {
            double s = score(queueOf(queues, a), priorityOf(priorityWeights, a), waitOf(waitSeconds, a));
            if (s > bestScore) {
                best = a;
                bestScore = s;
            }
        }
        return best;
    }

    private static int queueOf(Map<Approach, Integer> m, Approach a)   { Integer v = m.get(a); return v == null ? 0 : v; }
    private static int priorityOf(Map<Approach, Integer> m, Approach a) { Integer v = m.get(a); return v == null ? 0 : v; }
    private static long waitOf(Map<Approach, Long> m, Approach a)      { Long v = m.get(a);    return v == null ? 0L : v; }
}