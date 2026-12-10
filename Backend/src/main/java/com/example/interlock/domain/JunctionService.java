package com.example.interlock.application;

import com.example.interlock.domain.Approach;
import com.example.interlock.domain.EventType;
import com.example.interlock.domain.Junction;
import com.example.interlock.domain.Phase;
import com.example.interlock.domain.Scheduler;
import com.example.interlock.domain.TimingConfig;

import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.logging.Level;
import java.util.logging.Logger;

public final class JunctionService implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(JunctionService.class.getName());
    private static final Duration HOLD_RECHECK = Duration.ofSeconds(1);

    private final Map<String, JunctionRuntime> junctions = new ConcurrentHashMap<>();
    private final Scheduler scheduler = new Scheduler();

    private static final class JunctionRuntime {
        final Junction junction;
        final ScheduledExecutorService executor;
        final Set<String> seenEventIds = new HashSet<>();

        JunctionRuntime(Junction junction) {
            this.junction = junction;
            this.executor = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "junction-" + junction.id());
                t.setDaemon(true);
                return t;
            });
        }
    }


    public void createJunction(String id, Approach initialApproach, TimingConfig timing) {
        JunctionRuntime rt = new JunctionRuntime(new Junction(id, initialApproach, timing, Instant.now()));
        if (junctions.putIfAbsent(id, rt) != null) {
            rt.executor.shutdownNow();
            throw new IllegalStateException("Junction already exists: " + id);
        }
        rt.executor.execute(() -> safe(() -> armTimer(rt)));
    }

    public String ingest(String junctionId, TelemetryEvent event) {
        JunctionRuntime rt = find(junctionId);
        return call(rt, () -> {
            if (!rt.seenEventIds.add(event.eventId())) {
                return "DUPLICATE";
            }
            if (event.eventType() == EventType.VEHICLE_ARRIVED) {
                rt.junction.queues().arrived(event.approach());
                return "ACCEPTED";
            }
            boolean applied = rt.junction.queues().cleared(event.approach());
            return applied ? "ACCEPTED" : "CLAMPED";
        });
    }

    public Map<String, Object> snapshot(String junctionId) {
        JunctionRuntime rt = find(junctionId);
        return call(rt, () -> {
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

            Map<String, String> signals = new LinkedHashMap<>();
            for (Approach a : Approach.values()) {
                signals.put(a.name(), j.signalFor(a).name());
            }

            Map<String, Integer> queues = new LinkedHashMap<>();
            for (Approach a : Approach.values()) {
                queues.put(a.name(), j.queues().get(a));
            }

            Map<String, Object> result = new LinkedHashMap<>();
            result.put("id", j.id());
            result.put("mode", "AUTOMATIC");
            result.put("phase", phase);
            result.put("desired_signals", signals);
            result.put("queues", queues);
            return result;
        });
    }

    @Override
    public void close() {
        junctions.values().forEach(rt -> rt.executor.shutdownNow());
    }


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
        if (p.version() != version) {
            return;
        }
        Instant now = Instant.now();

        switch (p.step()) {
            case GREEN -> {
                Approach next = scheduler.pickNext(j.queues().snapshot(), p.approach());
                if (next == p.approach()) {
                    scheduleCheck(rt, version, HOLD_RECHECK);   // nobody needs the green yet
                    return;
                }
                j.advance(now, p.approach());                   // GREEN -> YELLOW
                armTimer(rt);
            }
            case YELLOW -> {
                j.advance(now, p.approach());                   // YELLOW -> ALL_RED
                armTimer(rt);
            }
            case ALL_RED -> {
                Approach next = scheduler.pickNext(j.queues().snapshot(), p.approach());
                j.advance(now, next);                           // ALL_RED -> GREEN for the chosen approach
                armTimer(rt);
            }
        }
    }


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

    private void safe(Runnable task) {
        try {
            task.run();
        } catch (Throwable t) {
            LOG.log(Level.SEVERE, "Junction task failed", t);
        }
    }
}