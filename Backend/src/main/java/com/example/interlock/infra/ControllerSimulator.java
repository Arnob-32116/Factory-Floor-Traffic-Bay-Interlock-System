package com.example.interlock.infra;

import com.example.interlock.domain.ControllerResult;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public final class ControllerSimulator implements AutoCloseable {

    @FunctionalInterface
    public interface Listener {
        void onResponse(String junctionId, long commandId, ControllerResult result);
    }

    private record Script(ControllerResult result, long delayMillis) {
    }

    private static final class Link {
        boolean online = true;
        Script next;
    }

    private static final long DEFAULT_DELAY_MILLIS = 150;

    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "controller-simulator");
        t.setDaemon(true);
        return t;
    });
    private final Map<String, Link> links = new HashMap<>();
    private volatile Listener listener;

    public void setListener(Listener listener) {
        this.listener = listener;
    }

    public synchronized void send(String junctionId, long commandId) {
        Link link = links.computeIfAbsent(junctionId, k -> new Link());
        if (!link.online) {
            return;                                   // offline: no response at all
        }
        Script script = link.next;
        link.next = null;
        if (script == null) {
            script = new Script(ControllerResult.ACK, DEFAULT_DELAY_MILLIS);
        }
        deliver(junctionId, commandId, script);
    }


    public synchronized void simulate(String junctionId, ControllerResult result, long delayMillis) {
        Link link = links.computeIfAbsent(junctionId, k -> new Link());
        if (result == ControllerResult.OFFLINE) {
            link.online = false;
            link.next = null;
            return;
        }
        link.online = true;
        link.next = new Script(result, Math.max(0, delayMillis));
    }

    public synchronized boolean isOnline(String junctionId) {
        Link link = links.get(junctionId);
        return link == null || link.online;
    }

    private void deliver(String junctionId, long commandId, Script script) {
        timer.schedule(() -> {
            Listener l = listener;
            if (l == null) {
                return;
            }
            try {
                l.onResponse(junctionId, commandId, script.result());
            } catch (RuntimeException ignored) {
                // e.g. the service is shutting down
            }
        }, script.delayMillis(), TimeUnit.MILLISECONDS);
    }

    @Override
    public void close() {
        timer.shutdownNow();
    }
}