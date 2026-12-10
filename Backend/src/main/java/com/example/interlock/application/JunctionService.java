package com.example.interlock.application;

import com.example.interlock.domain.Approach;
import com.example.interlock.domain.CommandType;
import com.example.interlock.domain.ControllerResult;
import com.example.interlock.domain.ControllerStatus;
import com.example.interlock.domain.EventType;
import com.example.interlock.domain.Junction;
import com.example.interlock.domain.Mode;
import com.example.interlock.domain.Phase;
import com.example.interlock.domain.PhaseStep;
import com.example.interlock.domain.Scheduler;
import com.example.interlock.domain.SignalState;
import com.example.interlock.domain.TimingConfig;
import com.example.interlock.domain.VehicleType;
import com.example.interlock.infra.ControllerSimulator;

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

/**
 * Concurrency strategy: every junction has its own single-thread scheduled
 * executor. Events, commands, controller responses and timer callbacks for a
 * junction all run on that one thread, so its state is never touched by two
 * threads at once and needs no locks. HTTP threads submit work and wait for the
 * result; nothing ever sleeps inside a request handler.
 */
public final class JunctionService implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(JunctionService.class.getName());

    private static final Duration HOLD_RECHECK = Duration.ofSeconds(1);
    private static final Duration PENDING_RECHECK = Duration.ofMillis(100);
    private static final Duration ACK_TIMEOUT = Duration.ofSeconds(3);
    private static final Duration RETRY_DELAY = Duration.ofSeconds(3);
    private static final Duration FAIL_SAFE_AFTER = Duration.ofSeconds(10);
    private static final Duration DEFAULT_MANUAL_DURATION = Duration.ofSeconds(30);
    private static final Duration MAX_MANUAL_DURATION = Duration.ofMinutes(10);
    private static final int AUDIT_CAP = 5000;

    private final Map<String, JunctionRuntime> junctions = new ConcurrentHashMap<>();
    private final Scheduler scheduler = new Scheduler();
    private final ControllerSimulator controller;

    private record PendingCommand(long id, Map<Approach, SignalState> desired, Instant sentAt) {
    }

    private static final class JunctionRuntime {
        final Junction junction;
        final ScheduledExecutorService executor;
        final Set<String> seenEventIds = new HashSet<>();
        final List<AuditEntry> audit = new ArrayList<>();
        long auditSeq;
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

    public JunctionService(ControllerSimulator controller) {
        this.controller = controller;
        controller.setListener(this::onControllerResponse);
    }

    // ================================================================ public API

    public void createJunction(String id, Approach initialApproach, TimingConfig timing) {
        JunctionRuntime rt = new JunctionRuntime(new Junction(id, initialApproach, timing, Instant.now()));
        if (junctions.putIfAbsent(id, rt) != null) {
            rt.executor.shutdownNow();
            throw new IllegalStateException("Junction already exists: " + id);
        }
        rt.executor.execute(() -> safe(() -> {
            audit(rt, "JUNCTION_CREATED", initialApproach, "Junction " + id + " created, starting GREEN on " + initialApproach);
            armTimer(rt);
            dispatch(rt);
        }));
    }

    /** Returns ACCEPTED, DUPLICATE or CLAMPED (a clear arrived for an empty queue). */
    public String ingest(String junctionId, TelemetryEvent event) {
        JunctionRuntime rt = find(junctionId);
        return call(rt, () -> {
            Junction j = rt.junction;
            if (!rt.seenEventIds.add(event.eventId())) {
                audit(rt, "EVENT", event.approach(), "Duplicate ignored: " + event.eventId());
                return "DUPLICATE";
            }

            String result;
            if (event.eventType() == EventType.VEHICLE_ARRIVED) {
                j.queues().arrived(event.approach());
                result = "ACCEPTED";
            } else {
                result = j.queues().cleared(event.approach()) ? "ACCEPTED" : "CLAMPED";
            }
            audit(rt, "EVENT", event.approach(),
                    event.eventType() + " " + event.vehicleType() + " " + event.vehicleId() + " -> " + result);

            if (event.vehicleType() == VehicleType.EMERGENCY) {
                if (event.eventType() == EventType.VEHICLE_ARRIVED) {
                    onEmergencyArrived(rt, event);
                } else {
                    onEmergencyCleared(rt, event);
                }
            }
            return result;
        });
    }

    /** Operator intents: MANUAL_GREEN_REQUEST and RETURN_TO_AUTOMATIC. */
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
                                afterPhaseChange(rt);   // phase was reset to ALL_RED
                            } else {
                                rearm(rt);              // resume the frozen phase and re-send the desired state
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

    /**
     * Controller simulation. Sets the controller's next response (ACK, NACK, delayed
     * ACK) or takes it offline, then re-sends the junction's current desired state so
     * the effect is visible immediately instead of at the next phase change.
     */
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

    /** Newest first. Any filter may be null. */
    public List<Map<String, Object>> history(String junctionId, String type, String approach, String mode, int limit) {
        JunctionRuntime rt = find(junctionId);
        return call(rt, () -> {
            List<Map<String, Object>> out = new ArrayList<>();
            for (int i = rt.audit.size() - 1; i >= 0 && out.size() < limit; i--) {
                AuditEntry a = rt.audit.get(i);
                if (type != null && !a.type().equalsIgnoreCase(type)) {
                    continue;
                }
                if (approach != null && (a.approach() == null || !a.approach().equalsIgnoreCase(approach))) {
                    continue;
                }
                if (mode != null && !a.mode().equalsIgnoreCase(mode)) {
                    continue;
                }
                out.add(a.toMap());
            }
            return out;
        });
    }

    @Override
    public void close() {
        junctions.values().forEach(rt -> rt.executor.shutdownNow());
    }

    // ===================================== emergency and manual (junction thread only)

    private void onEmergencyArrived(JunctionRuntime rt, TelemetryEvent event) {
        Junction j = rt.junction;
        Mode before = j.mode();
        boolean cancelledManual = j.registerEmergency(event.vehicleId(), event.approach());
        if (cancelledManual) {
            audit(rt, "OPERATOR_COMMAND", event.approach(), "Manual override cancelled by emergency vehicle " + event.vehicleId());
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
            // Never run ahead of an unacknowledged command. The ACK timeout guarantees
            // this wait ends: either the ACK arrives or the junction goes DEGRADED.
            scheduleCheck(rt, version, PENDING_RECHECK);
            return;
        }
        Instant now = Instant.now();

        switch (p.step()) {
            case GREEN -> {
                Approach target = j.target();
                if (target != null && target == p.approach()) {
                    scheduleCheck(rt, version, HOLD_RECHECK);       // emergency or manual wants this green
                    return;
                }
                if (target == null) {
                    Approach next = scheduler.pickNext(j.queues().snapshot(), p.approach());
                    if (next == p.approach()) {
                        scheduleCheck(rt, version, HOLD_RECHECK);   // nobody needs the green yet
                        return;
                    }
                }
                j.advance(now, p.approach());                       // GREEN -> YELLOW
                afterPhaseChange(rt);
            }
            case YELLOW -> {
                j.advance(now, p.approach());                       // YELLOW -> ALL_RED
                afterPhaseChange(rt);
            }
            case ALL_RED -> {
                Approach next = (j.target() != null)
                        ? j.target()
                        : scheduler.pickNext(j.queues().snapshot(), p.approach());
                j.advance(now, next);                               // ALL_RED -> GREEN for the chosen approach
                afterPhaseChange(rt);
            }
        }
    }

    private void afterPhaseChange(JunctionRuntime rt) {
        Phase p = rt.junction.phase();
        audit(rt, "PHASE_CHANGE", p.approach(), p.approach() + " -> " + p.step());
        rearm(rt);
    }

    /** Restart the step timer and send the desired state to the controller. */
    private void rearm(JunctionRuntime rt) {
        armTimer(rt);
        dispatch(rt);
    }

    // ============================== controller commands (junction thread only)

    /** Sends the current desired state to the controller and starts the ACK timeout. */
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

    /** Called on the controller simulator's thread; hands the response to the junction thread. */
    private void onControllerResponse(String junctionId, long commandId, ControllerResult result) {
        JunctionRuntime rt = junctions.get(junctionId);
        if (rt == null) {
            return;
        }
        try {
            rt.executor.execute(() -> safe(() -> handleResponse(rt, commandId, result)));
        } catch (RejectedExecutionException ignored) {
            // shutting down
        }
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

        // Actual state only changes on an ACK: this is the desired-vs-actual rule.
        j.setActualSignals(pending.desired());
        j.setControllerStatus(ControllerStatus.ONLINE);

        if (j.mode() == Mode.DEGRADED) {
            // The controller confirmed the frozen state, so the cycle can resume where it stopped.
            Mode before = j.mode();
            j.recover(Instant.now(), false);
            auditModeChange(rt, before);
            armTimer(rt);
            applyTarget(rt);
        }
    }

    private void onAckTimeout(JunctionRuntime rt, long commandId) {
        if (rt.pending == null || rt.pending.id() != commandId) {
            return;                                                 // answered or superseded
        }
        rt.pending = null;
        audit(rt, "CONTROLLER_RESPONSE", null,
                "No response to command #" + commandId + " within " + ACK_TIMEOUT.toSeconds() + "s");
        onControllerFailure(rt, ControllerStatus.UNRESPONSIVE);
    }

    /**
     * First failure: DEGRADED (cycle frozen, desired state re-sent every few seconds).
     * Still failing after FAIL_SAFE_AFTER: FAIL_SAFE (all red, needs the operator).
     */
    private void onControllerFailure(JunctionRuntime rt, ControllerStatus status) {
        Junction j = rt.junction;
        j.setControllerStatus(status);
        if (j.mode() == Mode.FAIL_SAFE) {
            return;                                                 // already in the safest state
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
            return;                                                 // recovered, or a newer fault
        }
        Mode before = j.mode();
        j.enterFailSafe();
        auditModeChange(rt, before);
        audit(rt, "PHASE_CHANGE", null, "FAIL_SAFE: all approaches RED");
        dispatch(rt);                                               // desired is now all red
    }

    // ============================================================== snapshot / audit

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

    private void audit(JunctionRuntime rt, String type, Approach approach, String message) {
        rt.audit.add(new AuditEntry(++rt.auditSeq, Instant.now().toString(), rt.junction.id(), type,
                approach == null ? null : approach.name(), rt.junction.mode().name(), message));
        if (rt.audit.size() > AUDIT_CAP) {
            rt.audit.remove(0);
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

    /** Exceptions in scheduled tasks are otherwise swallowed silently. */
    private void safe(Runnable task) {
        try {
            task.run();
        } catch (Throwable t) {
            LOG.log(Level.SEVERE, "Junction task failed", t);
        }
    }
}