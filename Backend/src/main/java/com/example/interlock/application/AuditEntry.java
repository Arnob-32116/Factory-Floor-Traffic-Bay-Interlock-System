package com.example.interlock.application;

import java.util.LinkedHashMap;
import java.util.Map;

public record AuditEntry(
        long id,
        String timestamp,
        String junctionId,
        String type,
        String approach,      // may be null
        String mode,
        String message) {

    public Map<String, Object> toMap() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("timestamp", timestamp);
        m.put("junction_id", junctionId);
        m.put("type", type);
        m.put("approach", approach);
        m.put("mode", mode);
        m.put("message", message);
        return m;
    }
}