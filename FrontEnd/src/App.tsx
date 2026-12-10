import { useCallback, useEffect, useRef, useState } from "react";
import { api } from "./api";
import type {
  Approach, ControllerResult, EventType, HistoryEntry,
  JunctionSnapshot, JunctionSummary, Mode, VehicleType,
} from "./api";
import "./App.css";

const APPROACHES: Approach[] = ["NORTH", "SOUTH", "EAST", "WEST"];
const VEHICLE_TYPES: VehicleType[] = ["EMERGENCY", "TRUCK", "FORKLIFT", "EMPLOYEE_VEHICLE"];

function App() {
  const [junctions, setJunctions] = useState<JunctionSummary[]>([]);
  const [currentId, setCurrentId] = useState<string>("");
  const [snap, setSnap] = useState<JunctionSnapshot | null>(null);
  const [history, setHistory] = useState<HistoryEntry[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [pending, setPending] = useState(false);
  const [newId, setNewId] = useState("");
  const [filterType, setFilterType] = useState("");
  const [filterApproach, setFilterApproach] = useState("");
  const [filterMode, setFilterMode] = useState("");
  const [stressRunning, setStressRunning] = useState(false);
  const eventCounter = useRef(0);

  // ---- polling
  const refresh = useCallback(async (id: string) => {
    try {
      const [s, h] = await Promise.all([
        api.snapshot(id),
        api.history(id, { type: filterType || undefined, approach: filterApproach || undefined, mode: filterMode || undefined, limit: 100 }),
      ]);
      setSnap(s);
      setHistory(h.entries);
      setError(null);
    } catch (e) {
      setError((e as Error).message);
    }
  }, [filterType, filterApproach, filterMode]);

  useEffect(() => {
    (async () => {
      try {
        const list = await api.listJunctions();
        setJunctions(list);
        if (list.length > 0 && !currentId) setCurrentId(list[0].id);
      } catch (e) {
        setError((e as Error).message);
      }
    })();
  }, [currentId]);

  useEffect(() => {
    if (!currentId) return;
    refresh(currentId);
    const t = setInterval(() => refresh(currentId), 1000);
    return () => clearInterval(t);
  }, [currentId, refresh]);

  // ---- actions
  const run = async <T,>(fn: () => Promise<T>) => {
    setPending(true);
    try {
      await fn();
      setError(null);
      if (currentId) await refresh(currentId);
    } catch (e) {
      setError((e as Error).message);
    } finally {
      setPending(false);
    }
  };

  const nextId = () => `ui-${Date.now()}-${eventCounter.current++}`;

  const lastVehicleIds = useRef<Record<string, string>>({});

  const sendEvent = (vehicle_type: VehicleType, event_type: EventType, approach: Approach) => {
    // For arrivals: generate a new unique vehicle id and remember it
    // For clears: reuse the last arrived vehicle id for that approach
    let vid: string;
    if (event_type === "VEHICLE_ARRIVED") {
      vid = `${vehicle_type.toLowerCase()}-${approach.toLowerCase()}-${Date.now()}-${eventCounter.current++}`;
      lastVehicleIds.current[approach] = vid;
    } else {
      vid = lastVehicleIds.current[approach] ?? `stale-${Date.now()}`;
    }
    return run(() =>
        api.postEvent({
          junction_id: currentId,
          event_id: nextId(),
          vehicle_id: vid,
          vehicle_type,
          event_type,
          approach,
          sequence_no: 2,                        // clears must be "newer" than arrivals
          timestamp: new Date().toISOString(),
        })
    );
  };

  const createJunction = () =>
      run(async () => {
        if (!newId.trim()) return;
        const created = await api.createJunction(newId.trim());
        setJunctions((prev) => [...prev, { id: created.id, mode: created.mode }]);
        setCurrentId(created.id);
        setNewId("");
      });

  const stressTest = async () => {
    setStressRunning(true);
    try {
      const base = { junction_id: currentId, sequence_no: 1, timestamp: new Date().toISOString() };
      const events = [
        { ...base, event_id: nextId(), vehicle_id: `s-${Date.now()}-1`, vehicle_type: "TRUCK" as VehicleType, event_type: "VEHICLE_ARRIVED" as EventType, approach: "EAST" as Approach },
        { ...base, event_id: nextId(), vehicle_id: `s-${Date.now()}-2`, vehicle_type: "EMERGENCY" as VehicleType, event_type: "VEHICLE_ARRIVED" as EventType, approach: "WEST" as Approach },
        { ...base, event_id: nextId(), vehicle_id: `s-${Date.now()}-3`, vehicle_type: "FORKLIFT" as VehicleType, event_type: "VEHICLE_ARRIVED" as EventType, approach: "SOUTH" as Approach },
        { ...base, event_id: nextId(), vehicle_id: `s-${Date.now()}-4`, vehicle_type: "EMPLOYEE_VEHICLE" as VehicleType, event_type: "VEHICLE_ARRIVED" as EventType, approach: "NORTH" as Approach },
        { ...base, event_id: nextId(), vehicle_id: `s-${Date.now()}-5`, vehicle_type: "TRUCK" as VehicleType, event_type: "VEHICLE_ARRIVED" as EventType, approach: "EAST" as Approach },
      ];
      await Promise.all(events.map(api.postEvent));
      if (currentId) await refresh(currentId);
    } catch (e) {
      setError((e as Error).message);
    } finally {
      setTimeout(() => setStressRunning(false), 500);
    }
  };

  const sigColor = (s: string) => s === "GREEN" ? "#22c55e" : s === "YELLOW" ? "#eab308" : "#ef4444";
  const modeBadge = (m: Mode) => `mode-${m.toLowerCase()}`;

  return (
      <div className="app">
        <header>
          <h1>Factory Floor Interlock — Operator Console</h1>
          <div className="controls-row">
            <label>
              Junction:&nbsp;
              <select value={currentId} onChange={(e) => setCurrentId(e.target.value)}>
                {junctions.map((j) => <option key={j.id} value={j.id}>{j.id} ({j.mode})</option>)}
              </select>
            </label>
            <input placeholder="New junction id" value={newId} onChange={(e) => setNewId(e.target.value)} />
            <button onClick={createJunction} disabled={pending || !newId.trim()}>Create</button>
          </div>
        </header>

        {error && <div className="error-banner">⚠ {error}</div>}

        {!snap && !error && <div className="loading">Loading…</div>}

        {snap && (
            <>
              <div className="badges">
                <span className={`badge ${modeBadge(snap.mode)}`}>Mode: {snap.mode}</span>
                <span className="badge">Controller: {snap.controller.status}</span>
                <span className="badge">Phase: {snap.phase.approach} {snap.phase.step} ({snap.phase.seconds_in_step.toFixed(1)}/{snap.phase.step_duration_seconds}s)</span>
                {snap.manual_override && (
                    <span className="badge">Manual: {snap.manual_override.approach} ({snap.manual_override.seconds_left.toFixed(0)}s left)</span>
                )}
                {Object.entries(snap.emergency_vehicles).map(([v, a]) => (
                    <span key={v} className="badge badge-emergency">🚨 {v} → {a}</span>
                ))}
              </div>

              <section className="intersection">
                <svg viewBox="0 0 400 400" className="svg">
                  <rect x="150" y="150" width="100" height="100" className="junction-box" />
                  {APPROACHES.map((a) => {
                    const cfg = {
                      NORTH: { x: 185, y: 20, w: 30, h: 120 },
                      SOUTH: { x: 185, y: 260, w: 30, h: 120 },
                      EAST:  { x: 260, y: 185, w: 120, h: 30 },
                      WEST:  { x: 20,  y: 185, w: 120, h: 30 },
                    }[a];
                    return (
                        <g key={a}>
                          <rect {...cfg} className="road" />
                          <rect
                              x={a === "EAST" ? 300 : a === "WEST" ? 40 : 195}
                              y={a === "NORTH" ? 30 : a === "SOUTH" ? 340 : 195}
                              width="10" height="10"
                              fill={sigColor(snap.desired_signals[a])}
                              stroke={sigColor(snap.actual_signals[a])}
                              strokeWidth="2"
                          />
                          <text x={cfg.x + cfg.w / 2} y={cfg.y + cfg.h / 2}
                                textAnchor="middle" className="label">
                            {a} (q={snap.queues[a]})
                          </text>
                        </g>
                    );
                  })}
                  <text x="200" y="205" textAnchor="middle" className="legend">Desired / Actual</text>
                </svg>
              </section>

              <section className="control-panel">
                <h2>Operator controls</h2>
                <div className="grid">
                  <div>
                    <h3>Arrivals</h3>
                    {VEHICLE_TYPES.map((v) => (
                        <div key={v} className="btn-row">
                          <span>{v}</span>
                          {APPROACHES.map((a) => (
                              <button key={a} disabled={pending}
                                      onClick={() => sendEvent(v, "VEHICLE_ARRIVED", a)}>{a[0]}</button>
                          ))}
                        </div>
                    ))}
                  </div>
                  <div>
                    <h3>Clear</h3>
                    <div className="btn-row">
                      {APPROACHES.map((a) => (
                          <button key={a} disabled={pending}
                                  onClick={() => sendEvent("TRUCK", "VEHICLE_CLEARED", a)}>{a[0]}</button>
                      ))}
                    </div>
                    <h3>Controller</h3>
                    <div className="btn-row">
                      {(["ACK", "NACK", "OFFLINE"] as ControllerResult[]).map((r) => (
                          <button key={r} disabled={pending}
                                  onClick={() => run(() => api.postAck(currentId, r))}>{r}</button>
                      ))}
                      <button disabled={pending}
                              onClick={() => run(() => api.postAck(currentId, "ACK", 5000))}>Delayed ACK</button>
                    </div>
                  </div>
                  <div>
                    <h3>Manual override</h3>
                    <div className="btn-row">
                      {APPROACHES.map((a) => (
                          <button key={a} disabled={pending}
                                  onClick={() => run(() => api.postCommand(currentId, "MANUAL_GREEN_REQUEST", a, 20))}>
                            {a[0]}
                          </button>
                      ))}
                    </div>
                    <button disabled={pending}
                            onClick={() => run(() => api.postCommand(currentId, "RETURN_TO_AUTOMATIC"))}>
                      Return to Automatic
                    </button>
                  </div>
                  <div>
                    <h3>Stress</h3>
                    <button className="stress" disabled={stressRunning || pending} onClick={stressTest}>
                      {stressRunning ? "Running…" : "⚡ Concurrent Stress Test"}
                    </button>
                  </div>
                </div>
              </section>

              <section className="history">
                <h2>Audit history</h2>
                <div className="filters">
                  <select value={filterType} onChange={(e) => setFilterType(e.target.value)}>
                    <option value="">All types</option>
                    {["EVENT", "PHASE_CHANGE", "MODE_CHANGE", "OPERATOR_COMMAND", "COMMAND_SENT", "CONTROLLER_RESPONSE", "CONTROLLER_SIMULATION", "SYSTEM", "JUNCTION_CREATED"].map((t) =>
                        <option key={t} value={t}>{t}</option>)}
                  </select>
                  <select value={filterApproach} onChange={(e) => setFilterApproach(e.target.value)}>
                    <option value="">All approaches</option>
                    {APPROACHES.map((a) => <option key={a} value={a}>{a}</option>)}
                  </select>
                  <select value={filterMode} onChange={(e) => setFilterMode(e.target.value)}>
                    <option value="">All modes</option>
                    {["AUTOMATIC", "MANUAL", "EMERGENCY", "DEGRADED", "FAIL_SAFE"].map((m) =>
                        <option key={m} value={m}>{m}</option>)}
                  </select>
                </div>
                <table>
                  <thead><tr><th>When</th><th>Type</th><th>Approach</th><th>Mode</th><th>Message</th></tr></thead>
                  <tbody>
                  {history.map((h) => (
                      <tr key={h.id}>
                        <td>{new Date(h.timestamp).toLocaleTimeString()}</td>
                        <td>{h.type}</td>
                        <td>{h.approach ?? "—"}</td>
                        <td>{h.mode}</td>
                        <td>{h.message}</td>
                      </tr>
                  ))}
                  </tbody>
                </table>
              </section>
            </>
        )}
      </div>
  );
}

export default App;