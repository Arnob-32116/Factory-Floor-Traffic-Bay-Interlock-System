package com.example.interlock.application;

import com.example.interlock.domain.Approach;
import com.example.interlock.domain.EventType;
import com.example.interlock.domain.VehicleType;

import java.time.Instant;

public record TelemetryEvent(
        String eventId,
        String vehicleId,
        VehicleType vehicleType,
        EventType eventType,
        Approach approach,
        long sequenceNo,
        Instant timestamp) {
}