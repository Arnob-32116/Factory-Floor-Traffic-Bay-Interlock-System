package com.example.interlock.domain;

import java.time.Duration;

public record TimingConfig(Duration minGreen, Duration yellow, Duration allRed) {

    public static TimingConfig defaults() {
        return new TimingConfig(Duration.ofSeconds(8), Duration.ofSeconds(5), Duration.ofSeconds(2));
    }

    public Duration durationOf(PhaseStep step) {
        return switch (step) {
            case GREEN -> minGreen;
            case YELLOW -> yellow;
            case ALL_RED -> allRed;
        };
    }
}