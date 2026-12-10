package com.example.interlock.api;

import com.example.interlock.application.JunctionService;
import com.example.interlock.application.TelemetryEvent;
import com.example.interlock.domain.Approach;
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
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.Executors;

public final class HttpApi {

    @FunctionalInterface
    private interface Route {
        void run(HttpExchange exchange) throws Exception;
    }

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

    private final JunctionService service;
    private final HttpServer server;
    private final Gson gson = new GsonBuilder()
            .setFieldNamingPolicy(FieldNamingPolicy.LOWER_CASE_WITH_UNDERSCORES)
            .create();

    public HttpApi(JunctionService service, int port) throws IOException {
        this.service = service;
        this.server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/api/telemetry/events", ex -> handle(ex, this::postEvent));
        server.createContext("/api/junctions", ex -> handle(ex, this::junctionsRoute));
        server.setExecutor(Executors.newFixedThreadPool(8));
    }

    public void start() {
        server.start();
    }

    public void stop() {
        server.stop(0);
    }


    private void postEvent(HttpExchange ex) throws Exception {
        if (!"POST".equals(ex.getRequestMethod())) {
            send(ex, 405, error("Use POST"));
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

    private void junctionsRoute(HttpExchange ex) throws Exception {
        String path = ex.getRequestURI().getPath().substring("/api/junctions".length());
        String method = ex.getRequestMethod();

        if (path.isEmpty() || path.equals("/")) {
            if (!"POST".equals(method)) {
                send(ex, 405, error("Use POST"));
                return;
            }
            createJunction(ex);
            return;
        }

        String[] parts = path.substring(1).split("/");
        if (parts.length == 1 && "GET".equals(method)) {
            send(ex, 200, service.snapshot(parts[0]));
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