package com.example.interlock.domain;

import java.time.Instant;
import java.util.Collections;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.Map;

public final class Junction {

    private final String id;
    private final TimingConfig timing;
    private final QueueState queues = new QueueState();
    private Phase phase;

    private Mode mode = Mode.AUTOMATIC;
    private Approach target;                       // approach that must get the next green, or null

    private Approach manualApproach;
    private Instant manualExpiresAt;
    private long manualToken;                      // changes whenever the manual override changes

    private final Map<String, Approach> emergencyVehicles = new LinkedHashMap<>();   // arrival order

    private Map<Approach, SignalState> actualSignals;
    private ControllerStatus controllerStatus = ControllerStatus.ONLINE;

    public Junction(String id, Approach initialApproach, TimingConfig timing, Instant now) {
        this.id = id;
        this.timing = timing;
        this.phase = Phase.start(initialApproach, now);
        this.actualSignals = signals();            // assume the controller starts in sync
    }

    // ------------------------------------------------------------ basic state

    public String id() { return id; }
    public TimingConfig timing() { return timing; }
    public QueueState queues() { return queues; }
    public Phase phase() { return phase; }
    public Mode mode() { return mode; }
    public Approach target() { return target; }
    public boolean isFaulted() { return mode == Mode.DEGRADED || mode == Mode.FAIL_SAFE; }

    /** Moves to the next clearance step. Frozen while the junction is faulted. */
    public void advance(Instant now, Approach nextGreen) {
        if (isFaulted()) {
            throw new IllegalStateException("Cannot advance the phase while in " + mode);
        }
        this.phase = phase.advance(now, nextGreen);
    }

    public SignalState signalFor(Approach approach) {
        if (mode == Mode.FAIL_SAFE) {
            return SignalState.RED;
        }
        if (approach != phase.approach()) {
            return SignalState.RED;
        }
        return switch (phase.step()) {
            case GREEN -> SignalState.GREEN;
            case YELLOW -> SignalState.YELLOW;
            case ALL_RED -> SignalState.RED;
        };
    }

    /** The desired signals. */
    public Map<Approach, SignalState> signals() {
        Map<Approach, SignalState> result = new EnumMap<>(Approach.class);
        for (Approach a : Approach.values()) {
            result.put(a, signalFor(a));
        }
        return result;
    }

    // ------------------------------------------------------ desired vs. actual

    public Map<Approach, SignalState> actualSignals() {
        return Collections.unmodifiableMap(actualSignals);
    }

    public void setActualSignals(Map<Approach, SignalState> signals) {
        this.actualSignals = new EnumMap<>(signals);
    }

    public ControllerStatus controllerStatus() { return controllerStatus; }

    public void setControllerStatus(ControllerStatus status) {
        this.controllerStatus = status;
    }

    // -------------------------------------------------------------- emergency

    /**
     * Policy: an emergency always wins. It cancels any manual override.
     * Returns true if a manual override was cancelled.
     */
    public boolean registerEmergency(String vehicleId, Approach approach) {
        emergencyVehicles.putIfAbsent(vehicleId, approach);
        boolean cancelledManual = manualExpiresAt != null;
        if (cancelledManual) {
            clearManual();
        }
        refreshBase();
        return cancelledManual;
    }

    public boolean clearEmergency(String vehicleId) {
        boolean removed = emergencyVehicles.remove(vehicleId) != null;
        if (removed) {
            refreshBase();
        }
        return removed;
    }

    public Map<String, Approach> emergencyVehicles() {
        return Collections.unmodifiableMap(emergencyVehicles);
    }

    // ----------------------------------------------------------------- manual

    /**
     * Policy: rejected during an emergency or while faulted. A second request
     * replaces the first (last valid request wins). Returns true if it replaced one.
     */
    public boolean requestManual(Approach approach, Instant expiresAt) {
        if (!emergencyVehicles.isEmpty()) {
            throw new IllegalStateException("Manual override rejected: an emergency is in progress");
        }
        if (isFaulted()) {
            throw new IllegalStateException("Manual override rejected: junction is in " + mode + " mode");
        }
        boolean replaced = manualExpiresAt != null;
        manualApproach = approach;
        manualExpiresAt = expiresAt;
        manualToken++;
        refreshBase();
        return replaced;
    }

    /** Ends the override if the token still matches (a newer override or an end invalidates it). */
    public boolean expireManual(long token) {
        if (manualExpiresAt == null || token != manualToken) {
            return false;
        }
        clearManual();
        refreshBase();
        return true;
    }

    /** RETURN_TO_AUTOMATIC outside a fault. Returns true if an override was actually ended. */
    public boolean endManual() {
        if (!emergencyVehicles.isEmpty()) {
            throw new IllegalStateException("Cannot return to automatic while an emergency is in progress");
        }
        if (manualExpiresAt == null) {
            return false;
        }
        clearManual();
        refreshBase();
        return true;
    }

    public Approach manualApproach() { return manualApproach; }
    public Instant manualExpiresAt() { return manualExpiresAt; }
    public long manualToken() { return manualToken; }

    // ------------------------------------------------------------------ faults

    public void enterDegraded() {
        if (!isFaulted()) {
            mode = Mode.DEGRADED;
        }
    }

    public void enterFailSafe() {
        mode = Mode.FAIL_SAFE;
    }


    public void recover(Instant now, boolean resetToAllRed) {
        if (resetToAllRed) {
            phase = phase.toAllRed(now);
        }
        mode = baseMode();
        target = baseTarget();
    }

    // ---------------------------------------------------------------- internals

    private void clearManual() {
        manualApproach = null;
        manualExpiresAt = null;
        manualToken++;
    }

    private Mode baseMode() {
        if (!emergencyVehicles.isEmpty()) {
            return Mode.EMERGENCY;
        }
        return manualExpiresAt != null ? Mode.MANUAL : Mode.AUTOMATIC;
    }

    private Approach baseTarget() {
        if (!emergencyVehicles.isEmpty()) {
            return emergencyVehicles.values().iterator().next();
        }
        return manualExpiresAt != null ? manualApproach : null;
    }

    /** The target always follows emergencies and manual state; the mode only changes when not faulted. */
    private void refreshBase() {
        if (!isFaulted()) {
            mode = baseMode();
        }
        target = baseTarget();
    }
}