package com.example.interlock.api;

import com.example.interlock.application.JunctionService;
import com.example.interlock.application.TelemetryEvent;
import com.example.interlock.domain.Approach;
import com.example.interlock.domain.CommandType;
import com.example.interlock.domain.ControllerResult;
import com.example.interlock.domain.EventType;
import com.example.interlock.domain.TimingConfig;
import com.example.interlock.domain.VehicleType;
import com.google.gson.FieldNamingPolicy;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonParseException;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.Executors;

/** Transport layer only: parse, validate, call the service, serialize. */
public final class HttpApi {

    @FunctionalInterface
    private interface Route {
        void run(HttpExchange exchange) throws Exception;
    }

    /** Request bodies. snake_case JSON maps onto these camelCase fields. */
    private static final class EventRequest {
        String junctionId;
        String eventId;
        String vehicleId;
        String vehicleType;
        String eventType;
        String approach;
        Long sequenceNo;
        String timestamp;
    }

    private static final class CreateJunctionRequest {
        String id;
        String initialApproach;
    }

    private static final class CommandRequest {
        String type;
        String approach;
        Long durationSeconds;
    }

    private static final class AckRequest {
        String junctionId;
        String result;
        Long delayMs;
    }

    private static final int DEFAULT_HISTORY_LIMIT = 200;
    private static final int MAX_HISTORY_LIMIT = 1000;
    private static final long MAX_ACK_DELAY_MILLIS = 60_000;

    private final JunctionService service;
    private final HttpServer server;
    private final Gson gson = new GsonBuilder()
            .setFieldNamingPolicy(FieldNamingPolicy.LOWER_CASE_WITH_UNDERSCORES)
            .create();

    public HttpApi(JunctionService service, int port) throws IOException {
        this.service = service;
        this.server = HttpServer.create(new InetSocketAddress("0.0.0.0", port), 0);
        server.createContext("/api/telemetry/events", ex -> handle(ex, this::postEvent));
        server.createContext("/api/controller/ack", ex -> handle(ex, this::postAck));
        server.createContext("/api/junctions", ex -> handle(ex, this::junctionsRoute));
        server.setExecutor(Executors.newFixedThreadPool(8));
    }

    public void start() {
        server.start();
    }

    public void stop() {
        server.stop(0);
    }

    // ------------------------------------------------------------------- routes

    private void postEvent(HttpExchange ex) throws Exception {
        if (!requireMethod(ex, "POST")) {
            return;
        }
        EventRequest req = readBody(ex, EventRequest.class);

        String junctionId = requireText(req.junctionId, "junction_id");
        TelemetryEvent event = new TelemetryEvent(
                requireText(req.eventId, "event_id"),
                requireText(req.vehicleId, "vehicle_id"),
                parseEnum(VehicleType.class, req.vehicleType, "vehicle_type"),
                parseEnum(EventType.class, req.eventType, "event_type"),
                parseEnum(Approach.class, req.approach, "approach"),
                requireSequence(req.sequenceNo),
                parseTimestamp(req.timestamp));

        String result = service.ingest(junctionId, event);

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("event_id", event.eventId());
        body.put("result", result);
        send(ex, 200, body);
    }

    /** Simulates the controller: ACK, NACK, OFFLINE, or a delayed ACK via delay_ms. */
    private void postAck(HttpExchange ex) throws Exception {
        if (!requireMethod(ex, "POST")) {
            return;
        }
        AckRequest req = readBody(ex, AckRequest.class);
        String junctionId = requireText(req.junctionId, "junction_id");
        ControllerResult result = parseEnum(ControllerResult.class, req.result, "result");
        long delay = (req.delayMs == null) ? 0 : req.delayMs;
        if (delay < 0 || delay > MAX_ACK_DELAY_MILLIS) {
            throw new IllegalArgumentException("delay_ms must be between 0 and " + MAX_ACK_DELAY_MILLIS);
        }
        send(ex, 200, service.simulateController(junctionId, result, delay));
    }

    private void junctionsRoute(HttpExchange ex) throws Exception {
        String path = ex.getRequestURI().getPath().substring("/api/junctions".length());
        String method = ex.getRequestMethod();

        if (path.isEmpty() || path.equals("/")) {
            if ("GET".equals(method)) {
                send(ex, 200, service.listJunctions());
                return;
            }
            if (!requireMethod(ex, "POST")) {
                return;
            }
            createJunction(ex);
            return;
        }


        String[] parts = path.substring(1).split("/");
        String id = parts[0];

        if (parts.length == 1 && "GET".equals(method)) {
            send(ex, 200, service.snapshot(id));
            return;
        }
        if (parts.length == 2 && parts[1].equals("commands")) {
            postCommand(ex, id);
            return;
        }
        if (parts.length == 2 && parts[1].equals("history")) {
            getHistory(ex, id);
            return;
        }
        send(ex, 404, error("No such route"));
    }

    private void createJunction(HttpExchange ex) throws Exception {
        CreateJunctionRequest req = readBody(ex, CreateJunctionRequest.class);
        String id = requireText(req.id, "id");
        Approach initial = (req.initialApproach == null)
                ? Approach.NORTH
                : parseEnum(Approach.class, req.initialApproach, "initial_approach");

        service.createJunction(id, initial, TimingConfig.defaults());
        send(ex, 201, service.snapshot(id));
    }

    private void postCommand(HttpExchange ex, String junctionId) throws Exception {
        if (!requireMethod(ex, "POST")) {
            return;
        }
        CommandRequest req = readBody(ex, CommandRequest.class);
        CommandType type = parseEnum(CommandType.class, req.type, "type");
        Approach approach = (req.approach == null) ? null : parseEnum(Approach.class, req.approach, "approach");
        Duration duration = (req.durationSeconds == null) ? null : Duration.ofSeconds(req.durationSeconds);

        send(ex, 200, service.command(junctionId, type, approach, duration));
    }

    private void getHistory(HttpExchange ex, String junctionId) throws Exception {
        if (!requireMethod(ex, "GET")) {
            return;
        }
        Map<String, String> q = parseQuery(ex.getRequestURI().getRawQuery());
        int limit = DEFAULT_HISTORY_LIMIT;
        if (q.containsKey("limit")) {
            limit = Integer.parseInt(q.get("limit"));
            if (limit < 1 || limit > MAX_HISTORY_LIMIT) {
                throw new IllegalArgumentException("limit must be between 1 and " + MAX_HISTORY_LIMIT);
            }
        }
        List<Map<String, Object>> entries =
                service.history(junctionId, q.get("type"), q.get("approach"), q.get("mode"), limit);

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("junction_id", junctionId);
        body.put("count", entries.size());
        body.put("entries", entries);
        send(ex, 200, body);
    }

    // ------------------------------------------------------------------ plumbing

    private void handle(HttpExchange ex, Route route) throws IOException {
        try {
            ex.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
            ex.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
            ex.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type");
            if ("OPTIONS".equals(ex.getRequestMethod())) {
                ex.sendResponseHeaders(204, -1);
                return;
            }
            route.run(ex);
        } catch (IllegalArgumentException | JsonParseException e) {
            send(ex, 400, error(e.getMessage()));
        } catch (NoSuchElementException e) {
            send(ex, 404, error(e.getMessage()));
        } catch (IllegalStateException e) {
            send(ex, 409, error(e.getMessage()));
        } catch (Exception e) {
            e.printStackTrace();
            send(ex, 500, error("Internal error"));
        } finally {
            ex.close();
        }
    }

    private boolean requireMethod(HttpExchange ex, String method) throws IOException {
        if (method.equals(ex.getRequestMethod())) {
            return true;
        }
        send(ex, 405, error("Use " + method));
        return false;
    }

    private <T> T readBody(HttpExchange ex, Class<T> type) throws IOException {
        String text = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        T body = gson.fromJson(text, type);
        if (body == null) {
            throw new IllegalArgumentException("Request body is empty");
        }
        return body;
    }

    private void send(HttpExchange ex, int status, Object body) throws IOException {
        byte[] bytes = gson.toJson(body).getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static Map<String, Object> error(String message) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", message);
        return body;
    }

    private static Map<String, String> parseQuery(String rawQuery) {
        Map<String, String> result = new HashMap<>();
        if (rawQuery == null || rawQuery.isEmpty()) {
            return result;
        }
        for (String pair : rawQuery.split("&")) {
            int eq = pair.indexOf('=');
            String key = URLDecoder.decode(eq < 0 ? pair : pair.substring(0, eq), StandardCharsets.UTF_8);
            String value = eq < 0 ? "" : URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
            if (!value.isEmpty()) {
                result.put(key, value);
            }
        }
        return result;
    }

    // ---------------------------------------------------------------- validation

    private static String requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing or empty field: " + field);
        }
        return value;
    }

    private static long requireSequence(Long value) {
        if (value == null || value < 0) {
            throw new IllegalArgumentException("sequence_no must be a non-negative number");
        }
        return value;
    }

    private static <E extends Enum<E>> E parseEnum(Class<E> type, String value, String field) {
        requireText(value, field);
        try {
            return Enum.valueOf(type, value);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid value for " + field + ": " + value);
        }
    }

    private static Instant parseTimestamp(String value) {
        requireText(value, "timestamp");
        try {
            return Instant.parse(value);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("timestamp must be ISO-8601, e.g. 2026-12-10T10:00:00Z");
        }
    }
}