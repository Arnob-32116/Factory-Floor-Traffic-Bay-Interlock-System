package com.example.interlock.infra;

import com.example.interlock.domain.Approach;
import com.example.interlock.domain.ControllerStatus;
import com.example.interlock.domain.JunctionSnapshot;
import com.example.interlock.domain.Mode;
import com.example.interlock.domain.PhaseStep;
import com.example.interlock.domain.SignalState;
import com.example.interlock.domain.TimingConfig;
import com.example.interlock.domain.VehicleType;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * SQLite persistence. All methods are synchronized: HTTP threads, timers and the
 * startup loader must not interleave writes on one connection. For a single-process
 * assessment, one connection + one lock is simpler and safer than a pool.
 */
public final class SqliteRepository implements AutoCloseable {

    private final Connection conn;

    public SqliteRepository(String dbPath) throws Exception {
        Path path = Path.of(dbPath);
        if (path.getParent() != null) {
            Files.createDirectories(path.getParent());
        }
        this.conn = DriverManager.getConnection("jdbc:sqlite:" + dbPath);
        try (Statement st = conn.createStatement()) {
            st.execute("PRAGMA journal_mode = WAL");
            st.execute("PRAGMA foreign_keys = ON");
        }
        createSchema();
    }

    private void createSchema() throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.executeUpdate("""
                CREATE TABLE IF NOT EXISTS junctions (
                    id TEXT PRIMARY KEY,
                    timing_min_green_ms INTEGER NOT NULL,
                    timing_yellow_ms INTEGER NOT NULL,
                    timing_all_red_ms INTEGER NOT NULL,
                    phase_approach TEXT NOT NULL,
                    phase_step TEXT NOT NULL,
                    phase_entered_at TEXT NOT NULL,
                    phase_version INTEGER NOT NULL,
                    mode TEXT NOT NULL,
                    manual_approach TEXT,
                    manual_expires_at TEXT,
                    manual_token INTEGER NOT NULL,
                    north_queue INTEGER NOT NULL,
                    south_queue INTEGER NOT NULL,
                    east_queue INTEGER NOT NULL,
                    west_queue INTEGER NOT NULL,
                    actual_north TEXT NOT NULL,
                    actual_south TEXT NOT NULL,
                    actual_east TEXT NOT NULL,
                    actual_west TEXT NOT NULL,
                    controller_status TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """);
            st.executeUpdate("""
                CREATE TABLE IF NOT EXISTS events (
                    event_id TEXT PRIMARY KEY,
                    junction_id TEXT NOT NULL,
                    received_at TEXT NOT NULL
                )
                """);
            st.executeUpdate("""
                CREATE TABLE IF NOT EXISTS vehicles (
                    junction_id TEXT NOT NULL,
                    vehicle_id TEXT NOT NULL,
                    approach TEXT NOT NULL,
                    vehicle_type TEXT NOT NULL,
                    last_sequence_no INTEGER NOT NULL,
                    arrived_at TEXT NOT NULL,
                    PRIMARY KEY (junction_id, vehicle_id)
                )
                """);
            st.executeUpdate("""
                CREATE TABLE IF NOT EXISTS audit_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    junction_id TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    type TEXT NOT NULL,
                    approach TEXT,
                    mode TEXT NOT NULL,
                    message TEXT NOT NULL
                )
                """);
            st.executeUpdate("CREATE INDEX IF NOT EXISTS idx_audit_junction ON audit_log(junction_id, id DESC)");
        }
    }

    // ----------------------------------------------------------- junctions

    public synchronized void saveJunction(JunctionSnapshot s, Instant now) throws SQLException {
        String sql = """
            INSERT INTO junctions (id, timing_min_green_ms, timing_yellow_ms, timing_all_red_ms,
                phase_approach, phase_step, phase_entered_at, phase_version,
                mode, manual_approach, manual_expires_at, manual_token,
                north_queue, south_queue, east_queue, west_queue,
                actual_north, actual_south, actual_east, actual_west,
                controller_status, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
                timing_min_green_ms=excluded.timing_min_green_ms,
                timing_yellow_ms=excluded.timing_yellow_ms,
                timing_all_red_ms=excluded.timing_all_red_ms,
                phase_approach=excluded.phase_approach,
                phase_step=excluded.phase_step,
                phase_entered_at=excluded.phase_entered_at,
                phase_version=excluded.phase_version,
                mode=excluded.mode,
                manual_approach=excluded.manual_approach,
                manual_expires_at=excluded.manual_expires_at,
                manual_token=excluded.manual_token,
                north_queue=excluded.north_queue,
                south_queue=excluded.south_queue,
                east_queue=excluded.east_queue,
                west_queue=excluded.west_queue,
                actual_north=excluded.actual_north,
                actual_south=excluded.actual_south,
                actual_east=excluded.actual_east,
                actual_west=excluded.actual_west,
                controller_status=excluded.controller_status,
                updated_at=excluded.updated_at
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            int i = 1;
            ps.setString(i++, s.id());
            ps.setLong(i++, s.timing().minGreen().toMillis());
            ps.setLong(i++, s.timing().yellow().toMillis());
            ps.setLong(i++, s.timing().allRed().toMillis());
            ps.setString(i++, s.phaseApproach().name());
            ps.setString(i++, s.phaseStep().name());
            ps.setString(i++, s.phaseEnteredAt().toString());
            ps.setLong(i++, s.phaseVersion());
            ps.setString(i++, s.mode().name());
            ps.setString(i++, s.manualApproach() == null ? null : s.manualApproach().name());
            ps.setString(i++, s.manualExpiresAt() == null ? null : s.manualExpiresAt().toString());
            ps.setLong(i++, s.manualToken());
            ps.setInt(i++, s.queues().get(Approach.NORTH));
            ps.setInt(i++, s.queues().get(Approach.SOUTH));
            ps.setInt(i++, s.queues().get(Approach.EAST));
            ps.setInt(i++, s.queues().get(Approach.WEST));
            ps.setString(i++, s.actualSignals().get(Approach.NORTH).name());
            ps.setString(i++, s.actualSignals().get(Approach.SOUTH).name());
            ps.setString(i++, s.actualSignals().get(Approach.EAST).name());
            ps.setString(i++, s.actualSignals().get(Approach.WEST).name());
            ps.setString(i++, s.controllerStatus().name());
            ps.setString(i, now.toString());
            ps.executeUpdate();
        }
    }

    public synchronized List<JunctionSnapshot> loadAllJunctions() throws SQLException {
        List<JunctionSnapshot> out = new ArrayList<>();
        String sql = "SELECT * FROM junctions";
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            while (rs.next()) {
                out.add(readSnapshot(rs));
            }
        }
        return out;
    }

    private JunctionSnapshot readSnapshot(ResultSet rs) throws SQLException {
        TimingConfig timing = new TimingConfig(
                Duration.ofMillis(rs.getLong("timing_min_green_ms")),
                Duration.ofMillis(rs.getLong("timing_yellow_ms")),
                Duration.ofMillis(rs.getLong("timing_all_red_ms")));

        Map<Approach, Integer> queues = new EnumMap<>(Approach.class);
        queues.put(Approach.NORTH, rs.getInt("north_queue"));
        queues.put(Approach.SOUTH, rs.getInt("south_queue"));
        queues.put(Approach.EAST, rs.getInt("east_queue"));
        queues.put(Approach.WEST, rs.getInt("west_queue"));

        Map<Approach, SignalState> actual = new EnumMap<>(Approach.class);
        actual.put(Approach.NORTH, SignalState.valueOf(rs.getString("actual_north")));
        actual.put(Approach.SOUTH, SignalState.valueOf(rs.getString("actual_south")));
        actual.put(Approach.EAST, SignalState.valueOf(rs.getString("actual_east")));
        actual.put(Approach.WEST, SignalState.valueOf(rs.getString("actual_west")));

        String manualApproach = rs.getString("manual_approach");
        String manualExpires = rs.getString("manual_expires_at");

        return new JunctionSnapshot(
                rs.getString("id"),
                timing,
                Approach.valueOf(rs.getString("phase_approach")),
                PhaseStep.valueOf(rs.getString("phase_step")),
                Instant.parse(rs.getString("phase_entered_at")),
                rs.getLong("phase_version"),
                Mode.valueOf(rs.getString("mode")),
                manualApproach == null ? null : Approach.valueOf(manualApproach),
                manualExpires == null ? null : Instant.parse(manualExpires),
                rs.getLong("manual_token"),
                queues, actual,
                ControllerStatus.valueOf(rs.getString("controller_status")));
    }

    /** Vehicles currently present at a junction, grouped by approach. */
    public synchronized Map<String, Approach> loadActiveEmergencies(String junctionId) throws SQLException {
        Map<String, Approach> out = new LinkedHashMap<>();
        String sql = "SELECT vehicle_id, approach FROM vehicles WHERE junction_id = ? AND vehicle_type = 'EMERGENCY'";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, junctionId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.put(rs.getString("vehicle_id"), Approach.valueOf(rs.getString("approach")));
                }
            }
        }
        return out;
    }

    public synchronized Map<String, Approach> loadAllActiveVehicles(String junctionId) throws SQLException {
        Map<String, Approach> out = new LinkedHashMap<>();
        String sql = "SELECT vehicle_id, approach FROM vehicles WHERE junction_id = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, junctionId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.put(rs.getString("vehicle_id"), Approach.valueOf(rs.getString("approach")));
                }
            }
        }
        return out;
    }

    // -------------------------------------------------------- event dedup

    /** Returns true if this event was already stored (i.e. this is the duplicate). */
    public synchronized boolean eventSeen(String eventId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT 1 FROM events WHERE event_id = ?")) {
            ps.setString(1, eventId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    public synchronized void recordEvent(String eventId, String junctionId, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT OR IGNORE INTO events (event_id, junction_id, received_at) VALUES (?, ?, ?)")) {
            ps.setString(1, eventId);
            ps.setString(2, junctionId);
            ps.setString(3, now.toString());
            ps.executeUpdate();
        }
    }

    // ------------------------------------------------------ vehicle tracking

    /** Returns the last sequence_no seen for this vehicle, or -1 if unknown. */
    public synchronized long lastSequenceFor(String junctionId, String vehicleId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT last_sequence_no FROM vehicles WHERE junction_id = ? AND vehicle_id = ?")) {
            ps.setString(1, junctionId);
            ps.setString(2, vehicleId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : -1L;
            }
        }
    }

    public synchronized void vehicleArrived(String junctionId, String vehicleId, String vehicleType,
                                            Approach approach, long sequenceNo, Instant now) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("""
                INSERT INTO vehicles (junction_id, vehicle_id, approach, vehicle_type, last_sequence_no, arrived_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(junction_id, vehicle_id) DO UPDATE SET
                    approach = excluded.approach,
                    vehicle_type = excluded.vehicle_type,
                    last_sequence_no = excluded.last_sequence_no,
                    arrived_at = excluded.arrived_at
                """)) {
            ps.setString(1, junctionId);
            ps.setString(2, vehicleId);
            ps.setString(3, approach.name());
            ps.setString(4, vehicleType);
            ps.setLong(5, sequenceNo);
            ps.setString(6, now.toString());
            ps.executeUpdate();
        }
    }

    /** Returns true if a vehicle row was deleted (i.e. the clear was applied). */
    /**
     * Clears the specified vehicle if found, otherwise falls back to clearing the
     * oldest vehicle on that approach. Returns the vehicle_id that was actually
     * cleared, or null if there was nothing to clear.
     */
    public synchronized String vehicleCleared(String junctionId, String vehicleId,
                                              Approach approach, long sequenceNo) throws SQLException {
        // Try the specific vehicle_id first.
        try (PreparedStatement ps = conn.prepareStatement(
                "DELETE FROM vehicles WHERE junction_id = ? AND vehicle_id = ? AND last_sequence_no <= ?")) {
            ps.setString(1, junctionId);
            ps.setString(2, vehicleId);
            ps.setLong(3, sequenceNo);
            if (ps.executeUpdate() > 0) {
                return vehicleId;
            }
        }
        // Fallback: clear the oldest vehicle on this approach (handles stale IDs).
        if (approach == null) {
            return null;
        }
        String oldestId = null;
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT vehicle_id FROM vehicles WHERE junction_id = ? AND approach = ? ORDER BY arrived_at ASC LIMIT 1")) {
            ps.setString(1, junctionId);
            ps.setString(2, approach.name());
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    oldestId = rs.getString(1);
                }
            }
        }
        if (oldestId == null) {
            return null;
        }
        try (PreparedStatement ps = conn.prepareStatement(
                "DELETE FROM vehicles WHERE junction_id = ? AND vehicle_id = ?")) {
            ps.setString(1, junctionId);
            ps.setString(2, oldestId);
            ps.executeUpdate();
        }
        return oldestId;
    }




    /** Rebuild per-approach queue counts from the vehicles table. */
    public synchronized Map<Approach, Integer> countQueues(String junctionId) throws SQLException {
        Map<Approach, Integer> out = new EnumMap<>(Approach.class);
        for (Approach a : Approach.values()) {
            out.put(a, 0);
        }
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT approach, COUNT(*) AS n FROM vehicles WHERE junction_id = ? GROUP BY approach")) {
            ps.setString(1, junctionId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.put(Approach.valueOf(rs.getString("approach")), rs.getInt("n"));
                }
            }
        }
        return out;
    }

    /** Fills priorityWeights (highest weight waiting) and waitSeconds (oldest arrival's age) per approach. */
    public synchronized void aggregateForScheduler(String junctionId,
                                                   Map<Approach, Integer> priorityWeights,
                                                   Map<Approach, Long> waitSeconds) throws SQLException {
        String sql = """
            SELECT approach, vehicle_type, MIN(arrived_at) AS oldest
            FROM vehicles WHERE junction_id = ?
            GROUP BY approach, vehicle_type
            """;
        java.time.Instant now = java.time.Instant.now();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, junctionId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Approach a = Approach.valueOf(rs.getString("approach"));
                    int w = VehicleType.valueOf(rs.getString("vehicle_type")).priorityWeight();
                    priorityWeights.merge(a, w, Math::max);
                    java.time.Instant oldest = java.time.Instant.parse(rs.getString("oldest"));
                    long age = java.time.Duration.between(oldest, now).getSeconds();
                    waitSeconds.merge(a, age, Math::max);
                }
            }
        }
    }

    // ----------------------------------------------------------- audit log

    public synchronized long recordAudit(String junctionId, Instant timestamp, String type,
                                         String approach, String mode, String message) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO audit_log (junction_id, timestamp, type, approach, mode, message) VALUES (?, ?, ?, ?, ?, ?)",
                Statement.RETURN_GENERATED_KEYS)) {
            ps.setString(1, junctionId);
            ps.setString(2, timestamp.toString());
            ps.setString(3, type);
            ps.setString(4, approach);
            ps.setString(5, mode);
            ps.setString(6, message);
            ps.executeUpdate();
            try (ResultSet keys = ps.getGeneratedKeys()) {
                return keys.next() ? keys.getLong(1) : -1L;
            }
        }
    }

    public synchronized List<Map<String, Object>> queryAudit(String junctionId, String type,
                                                             String approach, String mode, int limit)
            throws SQLException {
        StringBuilder sql = new StringBuilder(
                "SELECT id, timestamp, type, approach, mode, message FROM audit_log WHERE junction_id = ?");
        List<String> params = new ArrayList<>();
        params.add(junctionId);
        if (type != null)     { sql.append(" AND UPPER(type) = ?");     params.add(type.toUpperCase()); }
        if (approach != null) { sql.append(" AND UPPER(approach) = ?"); params.add(approach.toUpperCase()); }
        if (mode != null)     { sql.append(" AND UPPER(mode) = ?");     params.add(mode.toUpperCase()); }
        sql.append(" ORDER BY id DESC LIMIT ?");

        List<Map<String, Object>> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql.toString())) {
            int i = 1;
            for (String p : params) {
                ps.setString(i++, p);
            }
            ps.setInt(i, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("id", rs.getLong("id"));
                    m.put("timestamp", rs.getString("timestamp"));
                    m.put("junction_id", junctionId);
                    m.put("type", rs.getString("type"));
                    m.put("approach", rs.getString("approach"));
                    m.put("mode", rs.getString("mode"));
                    m.put("message", rs.getString("message"));
                    out.add(m);
                }
            }
        }
        return out;
    }

    @Override
    public synchronized void close() {
        try { conn.close(); } catch (SQLException ignored) { }
    }
}