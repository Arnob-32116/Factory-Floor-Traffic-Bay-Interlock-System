package com.example.interlock.domain;

public enum PhaseStep {
    GREEN, YELLOW, ALL_RED;

    public PhaseStep next() {
        return switch (this) {
            case GREEN -> YELLOW;
            case YELLOW -> ALL_RED;
            case ALL_RED -> GREEN;
        };
    }
}