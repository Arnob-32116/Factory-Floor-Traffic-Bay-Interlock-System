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
    private Approach target;

    private Approach manualApproach;
    private Instant manualExpiresAt;
    private long manualToken;

    private final Map<String, Approach> emergencyVehicles = new LinkedHashMap<>();

    private Map<Approach, SignalState> actualSignals;
    private ControllerStatus controllerStatus = ControllerStatus.ONLINE;

    public Junction(String id, Approach initialApproach, TimingConfig timing, Instant now) {
        this.id = id;
        this.timing = timing;
        this.phase = Phase.start(initialApproach, now);
        this.actualSignals = signals();
    }


    private Junction(String id, TimingConfig timing, Phase phase) {
        this.id = id;
        this.timing = timing;
        this.phase = phase;
        this.actualSignals = signals();
    }


    // ------------------------------------------------------------- persistence

    public JunctionSnapshot snapshot() {
        return new JunctionSnapshot(
                id, timing,
                phase.approach(), phase.step(), phase.enteredAt(), phase.version(),
                mode, manualApproach, manualExpiresAt, manualToken,
                queues.snapshot(), new EnumMap<>(actualSignals), controllerStatus);
    }

    /**
     * Rebuilds a junction after a restart. The controller's real state is unknown
     * (the process may have died mid-transition), so a restored junction never
     * resumes on its own: it comes back DEGRADED (or stays FAIL_SAFE) and the
     * service resumes it only after the controller ACKs the desired state.
     */
    public static Junction restore(JunctionSnapshot s, Map<String, Approach> emergencies) {
        Junction j = new Junction(s.id(), s.timing(),
                new Phase(s.phaseApproach(), s.phaseStep(), s.phaseEnteredAt(), s.phaseVersion()));
        for (Approach a : Approach.values()) {
            j.queues.set(a, s.queues().getOrDefault(a, 0));
        }
        j.actualSignals = new EnumMap<>(s.actualSignals());
        j.controllerStatus = s.controllerStatus();
        j.manualApproach = s.manualApproach();
        j.manualExpiresAt = s.manualExpiresAt();
        j.manualToken = s.manualToken();
        j.emergencyVehicles.putAll(emergencies);
        j.mode = (s.mode() == Mode.FAIL_SAFE) ? Mode.FAIL_SAFE : Mode.DEGRADED;
        j.target = j.baseTarget();
        return j;
    }

    // ------------------------------------------------------------ basic state

    public String id() { return id; }
    public TimingConfig timing() { return timing; }
    public QueueState queues() { return queues; }
    public Phase phase() { return phase; }
    public Mode mode() { return mode; }
    public Approach target() { return target; }
    public boolean isFaulted() { return mode == Mode.DEGRADED || mode == Mode.FAIL_SAFE; }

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

    public boolean expireManual(long token) {
        if (manualExpiresAt == null || token != manualToken) {
            return false;
        }
        clearManual();
        refreshBase();
        return true;
    }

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

    private void refreshBase() {
        if (!isFaulted()) {
            mode = baseMode();
        }
        target = baseTarget();
    }
}