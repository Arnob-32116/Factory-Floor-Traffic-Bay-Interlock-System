package com.example.interlock.domain;

import java.time.Instant;
import java.util.Map;

public record JunctionSnapshot(
        String id,
        TimingConfig timing,
        Approach phaseApproach,
        PhaseStep phaseStep,
        Instant phaseEnteredAt,
        long phaseVersion,
        Mode mode,
        Approach manualApproach,
        Instant manualExpiresAt,
        long manualToken,
        Map<Approach, Integer> queues,
        Map<Approach, SignalState> actualSignals,
        ControllerStatus controllerStatus) {
}