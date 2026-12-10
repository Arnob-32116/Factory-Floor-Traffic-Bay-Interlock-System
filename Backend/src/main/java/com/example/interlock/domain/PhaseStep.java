package com.example.interlock.domain;

import java.time.Duration;

public enum PhaseStep {
    GREEN(Duration.ZERO),
    YELLOW(Duration.ofSeconds(5)),
    ALL_RED(Duration.ofSeconds(2));

    private final Duration duration;

    PhaseStep(Duration duration) {
        this.duration = duration;
    }

    public Duration duration() {
        return duration;
    }

    public PhaseStep next() {
        return switch (this) {
            case GREEN -> YELLOW;
            case YELLOW -> ALL_RED;
            case ALL_RED -> GREEN;
        };
    }
}