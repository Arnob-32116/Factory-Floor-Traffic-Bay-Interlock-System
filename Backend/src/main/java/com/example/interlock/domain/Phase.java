package com.example.interlock.domain;

import java.time.Instant;

public final class Phase {

    private final Approach approach;
    private final PhaseStep step;
    private final Instant enteredAt;
    private final long version;

    public Phase(Approach approach, PhaseStep step, Instant enteredAt, long version) {
        this.approach = approach;
        this.step = step;
        this.enteredAt = enteredAt;
        this.version = version;
    }

    public static Phase start(Approach approach, Instant now) {
        return new Phase(approach, PhaseStep.GREEN, now, 0L);
    }


    public Phase advance(Instant now, Approach nextGreen) {
        Approach nextApproach = (step == PhaseStep.ALL_RED) ? nextGreen : approach;
        return new Phase(nextApproach, step.next(), now, version + 1);
    }

    public Phase toAllRed(Instant now) {
        return new Phase(approach, PhaseStep.ALL_RED, now, version + 1);
    }

    public Approach approach() { return approach; }
    public PhaseStep step() { return step; }
    public Instant enteredAt() { return enteredAt; }
    public long version() { return version; }
}