package com.example.interlock.application;

import com.example.interlock.domain.Approach;
import com.example.interlock.domain.CommandType;
import com.example.interlock.domain.ControllerResult;
import com.example.interlock.domain.ControllerStatus;
import com.example.interlock.domain.EventType;
import com.example.interlock.domain.Junction;
import com.example.interlock.domain.JunctionSnapshot;
import com.example.interlock.domain.Mode;
import com.example.interlock.domain.Phase;
import com.example.interlock.domain.PhaseStep;
import com.example.interlock.domain.Scheduler;
import com.example.interlock.domain.SignalState;
import com.example.interlock.domain.TimingConfig;
import com.example.interlock.domain.VehicleType;
import com.example.interlock.infra.ControllerSimulator;
import com.example.interlock.infra.SqliteRepository;
import com.example.interlock.domain.Scheduler;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.logging.Level;
import java.util.logging.Logger;

public final class JunctionService implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(JunctionService.class.getName());

    private static final Duration HOLD_RECHECK = Duration.ofSeconds(1);
    private static final Duration VEHICLE_CLEAR_RATE = Duration.ofSeconds(2);
    private static final Duration PENDING_RECHECK = Duration.ofMillis(100);
    private static final Duration ACK_TIMEOUT = Duration.ofSeconds(3);
    private static final Duration RETRY_DELAY = Duration.ofSeconds(3);
    private static final Duration FAIL_SAFE_AFTER = Duration.ofSeconds(10);
    private static final Duration DEFAULT_MANUAL_DURATION = Duration.ofSeconds(30);
    private static final Duration MAX_MANUAL_DURATION = Duration.ofMinutes(10);

    private final Map<String, JunctionRuntime> junctions = new ConcurrentHashMap<>();
    private final Scheduler scheduler = new Scheduler();
    private final ControllerSimulator controller;
    private final SqliteRepository repo;

    private record PendingCommand(long id, Map<Approach, SignalState> desired, Instant sentAt) { }

    private static final class JunctionRuntime {
        final Junction junction;
        final ScheduledExecutorService executor;
        final Set<String> seenEventIds = new HashSet<>();
        long commandSeq;
        PendingCommand pending;
        long degradedToken;

        JunctionRuntime(Junction junction) {
            this.junction = junction;
            this.executor = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "junction-" + junction.id());
                t.setDaemon(true);
                return t;
            });
        }
    }

    public JunctionService(ControllerSimulator controller, SqliteRepository repo) {
        this.controller = controller;
        this.repo = repo;
        controller.setListener(this::onControllerResponse);
    }

    // ============================================================ startup load

    /** Rehydrates all junctions from SQLite. Each one starts DEGRADED (or FAIL_SAFE) until the controller ACKs. */
    public void loadOnStartup() throws SQLException {
        for (JunctionSnapshot s : repo.loadAllJunctions()) {
            Map<String, Approach> emergencies = repo.loadActiveEmergencies(s.id());
            Junction j = Junction.restore(s, emergencies);
            JunctionRuntime rt = new JunctionRuntime(j);
            junctions.put(j.id(), rt);

            // Rebuild the dedup set for this junction so a replay after restart is still caught.
            // (In-memory only; SQLite is the authority via repo.eventSeen.)
            // Manually re-arm the manual expiry if it was still active.
            rt.executor.execute(() -> safe(() -> {
                audit(rt, "SYSTEM", null, "Junction restored from database: mode=" + j.mode());
                if (j.manualExpiresAt() != null) {
                    long remaining = Duration.between(Instant.now(), j.manualExpiresAt()).toMillis();
                    if (remaining > 0) {
                        rt.executor.schedule(() -> safe(() -> onManualExpiry(rt, j.manualToken())),
                                remaining, TimeUnit.MILLISECONDS);
                    } else {
                        // Already expired while we were down.
                        rt.executor.execute(() -> safe(() -> onManualExpiry(rt, j.manualToken())));
                    }
                }
                armTimer(rt);
                dispatch(rt);        // DEGRADED: desired state re-sent, waiting for ACK
            }));
        }
    }

    // ================================================================ public API

    public void createJunction(String id, Approach initialApproach, TimingConfig timing) {
        Junction j = new Junction(id, initialApproach, timing, Instant.now());
        JunctionRuntime rt = new JunctionRuntime(j);
        if (junctions.putIfAbsent(id, rt) != null) {
            rt.executor.shutdownNow();
            throw new IllegalStateException("Junction already exists: " + id);
        }
        rt.executor.execute(() -> safe(() -> {
            audit(rt, "JUNCTION_CREATED", initialApproach,
                    "Junction " + id + " created, starting GREEN on " + initialApproach);
            armTimer(rt);
            dispatch(rt);
        }));
    }

    public String ingest(String junctionId, TelemetryEvent event) {
        JunctionRuntime rt = find(junctionId);
        return call(rt, () -> {
            Junction j = rt.junction;

            // Dedup: memory set + SQLite (survives restart).
            if (!rt.seenEventIds.add(event.eventId())) {
                audit(rt, "EVENT", event.approach(), "Duplicate ignored: " + event.eventId());
                return "DUPLICATE";
            }
            try {
                if (repo.eventSeen(event.eventId())) {
                    audit(rt, "EVENT", event.approach(), "Duplicate ignored (db): " + event.eventId());
                    return "DUPLICATE";
                }
                repo.recordEvent(event.eventId(), junctionId, Instant.now());
            } catch (SQLException e) {
                throw new IllegalStateException("DB error while recording event", e);
            }

            Instant now = Instant.now();
            String result;
            if (event.eventType() == EventType.VEHICLE_ARRIVED) {
                long last = lastSeq(junctionId, event.vehicleId());
                if (event.sequenceNo() < last) {
                    audit(rt, "EVENT", event.approach(),
                            "Out-of-order ARRIVED ignored (seq=" + event.sequenceNo() + " < " + last + ")");
                    return "STALE";
                }
                try {
                    repo.vehicleArrived(junctionId, event.vehicleId(), event.vehicleType().name(),
                            event.approach(), event.sequenceNo(), now);
                } catch (SQLException e) {
                    throw new IllegalStateException("DB error while recording vehicle", e);
                }
                j.queues().arrived(event.approach());
                result = "ACCEPTED";
            } else {
                String clearedId;
                try {
                    clearedId = repo.vehicleCleared(junctionId, event.vehicleId(), event.approach(), event.sequenceNo());
                } catch (SQLException e) {
                    throw new IllegalStateException("DB error while clearing vehicle", e);
                }
                if (clearedId == null) {
                    result = "CLAMPED";
                } else {
                    j.queues().cleared(event.approach());
                    result = "ACCEPTED";
                    // If we cleared an emergency, drop it from the emergency map too
                    if (j.emergencyVehicles().containsKey(clearedId)) {
                        Mode beforeClear = j.mode();
                        j.clearEmergency(clearedId);
                        auditModeChange(rt, beforeClear);
                    }
                }
            }
            audit(rt, "EVENT", event.approach(),
                    event.eventType() + " " + event.vehicleType() + " " + event.vehicleId() + " -> " + result);

            if (event.vehicleType() == VehicleType.EMERGENCY) {
                if (event.eventType() == EventType.VEHICLE_ARRIVED && "ACCEPTED".equals(result)) {
                    onEmergencyArrived(rt, event);
                } else if (event.eventType() == EventType.VEHICLE_CLEARED && "ACCEPTED".equals(result)) {
                    onEmergencyCleared(rt, event);
                }
            }
            return result;
        });
    }

    public Map<String, Object> command(String junctionId, CommandType type, Approach approach, Duration duration) {
        if (duration != null && (duration.isZero() || duration.isNegative() || duration.compareTo(MAX_MANUAL_DURATION) > 0)) {
            throw new IllegalArgumentException("duration_seconds must be between 1 and " + MAX_MANUAL_DURATION.toSeconds());
        }
        JunctionRuntime rt = find(junctionId);
        return call(rt, () -> {
            Junction j = rt.junction;
            Mode before = j.mode();
            try {
                switch (type) {
                    case MANUAL_GREEN_REQUEST -> {
                        if (approach == null) {
                            throw new IllegalArgumentException("approach is required for MANUAL_GREEN_REQUEST");
                        }
                        Duration d = (duration == null) ? DEFAULT_MANUAL_DURATION : duration;
                        boolean replaced = j.requestManual(approach, Instant.now().plus(d));
                        long token = j.manualToken();
                        rt.executor.schedule(() -> safe(() -> onManualExpiry(rt, token)),
                                d.toMillis(), TimeUnit.MILLISECONDS);
                        audit(rt, "OPERATOR_COMMAND", approach, "MANUAL_GREEN_REQUEST accepted"
                                + (replaced ? " (replaced the previous override)" : "")
                                + ", expires in " + d.toSeconds() + "s");
                        auditModeChange(rt, before);
                        applyTarget(rt);
                    }
                    case RETURN_TO_AUTOMATIC -> {
                        if (j.isFaulted()) {
                            boolean failSafe = j.mode() == Mode.FAIL_SAFE;
                            j.recover(Instant.now(), failSafe);
                            rt.pending = null;
                            audit(rt, "OPERATOR_COMMAND", null,
                                    "RETURN_TO_AUTOMATIC accepted: operator cleared " + (failSafe ? "FAIL_SAFE" : "DEGRADED"));
                            auditModeChange(rt, before);
                            if (failSafe) {
                                afterPhaseChange(rt);
                            } else {
                                rearm(rt);
                            }
                        } else {
                            boolean ended = j.endManual();
                            audit(rt, "OPERATOR_COMMAND", null, "RETURN_TO_AUTOMATIC accepted"
                                    + (ended ? ": manual override ended" : " (already automatic, no change)"));
                            auditModeChange(rt, before);
                        }
                    }
                }
            } catch (IllegalStateException ex) {
                audit(rt, "OPERATOR_COMMAND", approach, type + " rejected: " + ex.getMessage());
                throw ex;
            }
            return snapshotOf(rt);
        });
    }

    public Map<String, Object> simulateController(String junctionId, ControllerResult result, long delayMillis) {
        JunctionRuntime rt = find(junctionId);
        return call(rt, () -> {
            controller.simulate(junctionId, result, delayMillis);
            audit(rt, "CONTROLLER_SIMULATION", null, "Operator set controller: " + result
                    + (delayMillis > 0 ? " delayed " + delayMillis + "ms" : ""));
            dispatch(rt);
            return snapshotOf(rt);
        });
    }

    public Map<String, Object> snapshot(String junctionId) {
        JunctionRuntime rt = find(junctionId);
        return call(rt, () -> snapshotOf(rt));
    }

    public java.util.List<java.util.Map<String, Object>> listJunctions() {
        java.util.List<java.util.Map<String, Object>> out = new java.util.ArrayList<>();
        for (JunctionRuntime rt : junctions.values()) {
            java.util.Map<String, Object> m = new java.util.LinkedHashMap<>();
            m.put("id", rt.junction.id());
            m.put("mode", rt.junction.mode().name());
            out.add(m);
        }
        out.sort(java.util.Comparator.comparing(m -> (String) m.get("id")));
        return out;
    }


    public List<Map<String, Object>> history(String junctionId, String type, String approach, String mode, int limit) {
        JunctionRuntime rt = find(junctionId);
        return call(rt, () -> {
            try {
                return repo.queryAudit(junctionId, type, approach, mode, limit);
            } catch (SQLException e) {
                throw new IllegalStateException("DB error while reading audit", e);
            }
        });
    }

    @Override
    public void close() {
        junctions.values().forEach(rt -> rt.executor.shutdownNow());
        repo.close();
    }

    // ===================================== emergency and manual (junction thread only)

    private void onEmergencyArrived(JunctionRuntime rt, TelemetryEvent event) {
        Junction j = rt.junction;
        Mode before = j.mode();
        boolean cancelledManual = j.registerEmergency(event.vehicleId(), event.approach());
        if (cancelledManual) {
            audit(rt, "OPERATOR_COMMAND", event.approach(),
                    "Manual override cancelled by emergency vehicle " + event.vehicleId());
        }
        auditModeChange(rt, before);
        applyTarget(rt);
    }

    private void onEmergencyCleared(JunctionRuntime rt, TelemetryEvent event) {
        Junction j = rt.junction;
        Mode before = j.mode();
        j.clearEmergency(event.vehicleId());
        auditModeChange(rt, before);
    }

    private void onManualExpiry(JunctionRuntime rt, long token) {
        Junction j = rt.junction;
        Mode before = j.mode();
        if (j.expireManual(token)) {
            audit(rt, "OPERATOR_COMMAND", null, "Manual override expired");
            auditModeChange(rt, before);
        }
    }

    private void applyTarget(JunctionRuntime rt) {
        Junction j = rt.junction;
        Approach target = j.target();
        if (j.isFaulted() || target == null) {
            return;
        }
        Phase p = j.phase();
        if (p.step() == PhaseStep.GREEN && p.approach() != target) {
            j.advance(Instant.now(), p.approach());
            afterPhaseChange(rt);
        }
    }

    // ================================================ timers (junction thread only)

    private void armTimer(JunctionRuntime rt) {
        Phase p = rt.junction.phase();
        scheduleCheck(rt, p.version(), rt.junction.timing().durationOf(p.step()));
    }

    private void scheduleCheck(JunctionRuntime rt, long version, Duration delay) {
        rt.executor.schedule(() -> safe(() -> onTimer(rt, version)), delay.toMillis(), TimeUnit.MILLISECONDS);
    }

    private void onTimer(JunctionRuntime rt, long version) {
        Junction j = rt.junction;
        Phase p = j.phase();
        if (p.version() != version || j.isFaulted()) {
            return;
        }
        if (rt.pending != null) {
            scheduleCheck(rt, version, PENDING_RECHECK);
            return;
        }
        Instant now = Instant.now();

        switch (p.step()) {
            case GREEN -> {
                // Cars drive through: while green, one vehicle leaves the approach every
                // VEHICLE_CLEAR_RATE. This runs on the junction's thread, so it can't race
                // with operator clears — the two simply decrement by 1 each time.
                if (j.queues().get(p.approach()) > 0) {
                    try {
                        String cleared = repo.vehicleCleared(junctionId(rt), null, p.approach(), Long.MAX_VALUE);
                        if (cleared != null) {
                            j.queues().cleared(p.approach());
                            audit(rt, "AUTO_CLEAR", p.approach(),
                                    "Vehicle " + cleared + " cleared on green (queue=" + j.queues().get(p.approach()) + ")");
                        }
                    } catch (SQLException e) {
                        LOG.log(Level.WARNING, "Auto-clear failed", e);
                    }
                }

                Approach target = j.target();
                if (target != null && target == p.approach()) {
                    scheduleCheck(rt, version, VEHICLE_CLEAR_RATE);
                    return;
                }
                if (target == null) {
                    Approach next = pickNext(rt, p.approach());
                    if (next == p.approach()) {
                        scheduleCheck(rt, version, VEHICLE_CLEAR_RATE);
                        return;
                    }
                }
                j.advance(now, p.approach());
                afterPhaseChange(rt);
            }
            case YELLOW -> {
                j.advance(now, p.approach());
                afterPhaseChange(rt);
            }
            case ALL_RED -> {
                Approach next = (j.target() != null)
                        ? j.target()
                        : pickNext(rt, p.approach());
                j.advance(now, next);
                afterPhaseChange(rt);
            }
        }
    }

    private Approach pickNext(JunctionRuntime rt, Approach current) {
        try {
            Map<Approach, Integer> queues = rt.junction.queues().snapshot();
            Map<Approach, Integer> weights = new java.util.EnumMap<>(Approach.class);
            Map<Approach, Long> waits = new java.util.EnumMap<>(Approach.class);
            for (Approach a : Approach.values()) {
                weights.put(a, 0);
                waits.put(a, 0L);
            }
            repo.aggregateForScheduler(rt.junction.id(), weights, waits);
            return scheduler.pickNext(queues, weights, waits, current);
        } catch (java.sql.SQLException e) {
            return current;
        }
    }


    private void afterPhaseChange(JunctionRuntime rt) {
        Phase p = rt.junction.phase();
        audit(rt, "PHASE_CHANGE", p.approach(), p.approach() + " -> " + p.step());
        rearm(rt);
    }

    private void rearm(JunctionRuntime rt) {
        armTimer(rt);
        dispatch(rt);
    }

    // ============================== controller commands (junction thread only)

    private void dispatch(JunctionRuntime rt) {
        Junction j = rt.junction;
        long id = ++rt.commandSeq;
        Map<Approach, SignalState> desired = j.signals();
        rt.pending = new PendingCommand(id, desired, Instant.now());
        j.setControllerStatus(ControllerStatus.AWAITING_ACK);
        audit(rt, "COMMAND_SENT", null, "#" + id + " " + describe(desired));
        controller.send(j.id(), id);
        rt.executor.schedule(() -> safe(() -> onAckTimeout(rt, id)), ACK_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    private void onControllerResponse(String junctionId, long commandId, ControllerResult result) {
        JunctionRuntime rt = junctions.get(junctionId);
        if (rt == null) {
            return;
        }
        try {
            rt.executor.execute(() -> safe(() -> handleResponse(rt, commandId, result)));
        } catch (RejectedExecutionException ignored) { }
    }

    private void handleResponse(JunctionRuntime rt, long commandId, ControllerResult result) {
        Junction j = rt.junction;
        PendingCommand pending = rt.pending;
        if (pending == null || pending.id() != commandId) {
            audit(rt, "CONTROLLER_RESPONSE", null,
                    result + " for command #" + commandId + " ignored (late, superseded or already handled)");
            return;
        }
        rt.pending = null;
        audit(rt, "CONTROLLER_RESPONSE", null, result + " for command #" + commandId);

        if (result != ControllerResult.ACK) {
            onControllerFailure(rt, result == ControllerResult.NACK ? ControllerStatus.REJECTED : ControllerStatus.UNRESPONSIVE);
            return;
        }

        j.setActualSignals(pending.desired());
        j.setControllerStatus(ControllerStatus.ONLINE);

        if (j.mode() == Mode.DEGRADED) {
            Mode before = j.mode();
            j.recover(Instant.now(), false);
            auditModeChange(rt, before);
            armTimer(rt);
            applyTarget(rt);
        }
    }

    private void onAckTimeout(JunctionRuntime rt, long commandId) {
        if (rt.pending == null || rt.pending.id() != commandId) {
            return;
        }
        rt.pending = null;
        audit(rt, "CONTROLLER_RESPONSE", null,
                "No response to command #" + commandId + " within " + ACK_TIMEOUT.toSeconds() + "s");
        onControllerFailure(rt, ControllerStatus.UNRESPONSIVE);
    }

    private void onControllerFailure(JunctionRuntime rt, ControllerStatus status) {
        Junction j = rt.junction;
        j.setControllerStatus(status);
        if (j.mode() == Mode.FAIL_SAFE) {
            return;
        }
        if (!j.isFaulted()) {
            Mode before = j.mode();
            j.enterDegraded();
            auditModeChange(rt, before);
            long token = ++rt.degradedToken;
            rt.executor.schedule(() -> safe(() -> onFailSafeCheck(rt, token)),
                    FAIL_SAFE_AFTER.toMillis(), TimeUnit.MILLISECONDS);
        }
        rt.executor.schedule(() -> safe(() -> retry(rt)), RETRY_DELAY.toMillis(), TimeUnit.MILLISECONDS);
    }

    private void retry(JunctionRuntime rt) {
        if (rt.junction.mode() == Mode.DEGRADED && rt.pending == null) {
            dispatch(rt);
        }
    }

    private void onFailSafeCheck(JunctionRuntime rt, long token) {
        Junction j = rt.junction;
        if (j.mode() != Mode.DEGRADED || rt.degradedToken != token) {
            return;
        }
        Mode before = j.mode();
        j.enterFailSafe();
        auditModeChange(rt, before);
        audit(rt, "PHASE_CHANGE", null, "FAIL_SAFE: all approaches RED");
        dispatch(rt);
    }

    // ============================================================== snapshot / audit / persist

    private Map<String, Object> snapshotOf(JunctionRuntime rt) {
        Junction j = rt.junction;
        Phase p = j.phase();
        Instant now = Instant.now();

        Map<String, Object> phase = new LinkedHashMap<>();
        phase.put("approach", p.approach().name());
        phase.put("step", p.step().name());
        phase.put("version", p.version());
        phase.put("entered_at", p.enteredAt().toString());
        phase.put("seconds_in_step", Duration.between(p.enteredAt(), now).toMillis() / 1000.0);
        phase.put("step_duration_seconds", j.timing().durationOf(p.step()).toMillis() / 1000.0);

        Map<String, Object> controllerInfo = new LinkedHashMap<>();
        controllerInfo.put("status", j.controllerStatus().name());
        controllerInfo.put("simulator_online", controller.isOnline(j.id()));
        controllerInfo.put("pending_command_id", rt.pending == null ? null : rt.pending.id());

        Map<String, Integer> queues = new LinkedHashMap<>();
        for (Approach a : Approach.values()) {
            queues.put(a.name(), j.queues().get(a));
        }

        Map<String, String> emergencies = new LinkedHashMap<>();
        j.emergencyVehicles().forEach((vehicleId, approach) -> emergencies.put(vehicleId, approach.name()));

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("id", j.id());
        result.put("mode", j.mode().name());
        result.put("phase", phase);
        result.put("desired_signals", signalMap(j.signals()));
        result.put("actual_signals", signalMap(j.actualSignals()));
        result.put("controller", controllerInfo);
        result.put("target_approach", j.target() == null ? null : j.target().name());
        if (j.manualExpiresAt() != null) {
            Map<String, Object> manual = new LinkedHashMap<>();
            manual.put("approach", j.manualApproach().name());
            manual.put("expires_at", j.manualExpiresAt().toString());
            manual.put("seconds_left", Math.max(0, Duration.between(now, j.manualExpiresAt()).toMillis() / 1000.0));
            result.put("manual_override", manual);
        }
        result.put("emergency_vehicles", emergencies);
        result.put("queues", queues);
        return result;
    }

    private static Map<String, String> signalMap(Map<Approach, SignalState> signals) {
        Map<String, String> out = new LinkedHashMap<>();
        for (Approach a : Approach.values()) {
            out.put(a.name(), signals.get(a).name());
        }
        return out;
    }

    private static String describe(Map<Approach, SignalState> signals) {
        StringBuilder sb = new StringBuilder();
        for (Approach a : Approach.values()) {
            if (sb.length() > 0) {
                sb.append(' ');
            }
            sb.append(a.name().charAt(0)).append('=').append(signals.get(a));
        }
        return sb.toString();
    }

    private void auditModeChange(JunctionRuntime rt, Mode before) {
        Mode after = rt.junction.mode();
        if (before != after) {
            audit(rt, "MODE_CHANGE", rt.junction.target(), before + " -> " + after);
        }
    }

    /** Single touch point: every state change goes through here, which also persists. */
    private void audit(JunctionRuntime rt, String type, Approach approach, String message) {
        Instant now = Instant.now();
        try {
            repo.recordAudit(rt.junction.id(), now, type,
                    approach == null ? null : approach.name(),
                    rt.junction.mode().name(), message);
            repo.saveJunction(rt.junction.snapshot(), now);
        } catch (SQLException e) {
            LOG.log(Level.SEVERE, "Failed to persist state for " + rt.junction.id(), e);
        }
    }

    private long lastSeq(String junctionId, String vehicleId) {
        try {
            return repo.lastSequenceFor(junctionId, vehicleId);
        } catch (SQLException e) {
            throw new IllegalStateException("DB error while reading sequence", e);
        }
    }

    // ================================================================== helpers

    private JunctionRuntime find(String id) {
        JunctionRuntime rt = junctions.get(id);
        if (rt == null) {
            throw new NoSuchElementException("Unknown junction: " + id);
        }
        return rt;
    }

    private static String junctionId(JunctionRuntime rt) {
        return rt.junction.id();
    }

    private <T> T call(JunctionRuntime rt, Callable<T> task) {
        try {
            return rt.executor.submit(task).get(5, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException re) {
                throw re;
            }
            throw new IllegalStateException(cause);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for junction", e);
        } catch (TimeoutException e) {
            throw new IllegalStateException("Junction did not respond in time", e);
        }
    }

    private void safe(Runnable task) {
        try {
            task.run();
        } catch (Throwable t) {
            LOG.log(Level.SEVERE, "Junction task failed", t);
        }
    }
}