const BASE = "http://localhost:8080";

export type Approach = "NORTH" | "SOUTH" | "EAST" | "WEST";
export type SignalState = "RED" | "YELLOW" | "GREEN";
export type Mode = "AUTOMATIC" | "MANUAL" | "EMERGENCY" | "DEGRADED" | "FAIL_SAFE";
export type VehicleType = "EMERGENCY" | "TRUCK" | "FORKLIFT" | "EMPLOYEE_VEHICLE";
export type EventType = "VEHICLE_ARRIVED" | "VEHICLE_CLEARED";
export type CommandType = "MANUAL_GREEN_REQUEST" | "RETURN_TO_AUTOMATIC";
export type ControllerResult = "ACK" | "NACK" | "OFFLINE";

export interface JunctionSnapshot {
    id: string;
    mode: Mode;
    phase: {
        approach: Approach;
        step: "GREEN" | "YELLOW" | "ALL_RED";
        version: number;
        entered_at: string;
        seconds_in_step: number;
        step_duration_seconds: number;
    };
    desired_signals: Record<Approach, SignalState>;
    actual_signals: Record<Approach, SignalState>;
    controller: {
        status: string;
        simulator_online: boolean;
        pending_command_id: number | null;
    };
    target_approach: Approach | null;
    manual_override?: { approach: Approach; expires_at: string; seconds_left: number };
    emergency_vehicles: Record<string, Approach>;
    queues: Record<Approach, number>;
}

export interface JunctionSummary { id: string; mode: Mode }
export interface HistoryEntry {
    id: number; timestamp: string; junction_id: string;
    type: string; approach: string | null; mode: string; message: string;
}

async function jfetch<T>(path: string, init?: RequestInit): Promise<T> {
    const res = await fetch(`${BASE}${path}`, {
        ...init,
        headers: { "Content-Type": "application/json", ...(init?.headers ?? {}) },
    });
    const text = await res.text();
    const data = text ? JSON.parse(text) : null;
    if (!res.ok) {
        throw new Error(data?.error ?? `HTTP ${res.status}`);
    }
    return data as T;
}

export const api = {
    listJunctions: () => jfetch<JunctionSummary[]>("/api/junctions"),
    snapshot: (id: string) => jfetch<JunctionSnapshot>(`/api/junctions/${id}`),
    createJunction: (id: string, initial_approach: Approach = "NORTH") =>
        jfetch<JunctionSnapshot>("/api/junctions", {
            method: "POST", body: JSON.stringify({ id, initial_approach }),
        }),
    postEvent: (e: {
        junction_id: string; event_id: string; vehicle_id: string;
        vehicle_type: VehicleType; event_type: EventType; approach: Approach;
        sequence_no: number; timestamp: string;
    }) => jfetch<{ event_id: string; result: string }>("/api/telemetry/events", {
        method: "POST", body: JSON.stringify(e),
    }),
    postCommand: (id: string, type: CommandType, approach?: Approach, duration_seconds?: number) =>
        jfetch<JunctionSnapshot>(`/api/junctions/${id}/commands`, {
            method: "POST",
            body: JSON.stringify({ type, approach, duration_seconds }),
        }),
    postAck: (junction_id: string, result: ControllerResult, delay_ms?: number) =>
        jfetch<JunctionSnapshot>("/api/controller/ack", {
            method: "POST", body: JSON.stringify({ junction_id, result, delay_ms }),
        }),
    history: (id: string, filters: { type?: string; approach?: string; mode?: string; limit?: number }) => {
        const q = new URLSearchParams();
        if (filters.type) q.set("type", filters.type);
        if (filters.approach) q.set("approach", filters.approach);
        if (filters.mode) q.set("mode", filters.mode);
        q.set("limit", String(filters.limit ?? 100));
        return jfetch<{ junction_id: string; count: number; entries: HistoryEntry[] }>(
            `/api/junctions/${id}/history?${q.toString()}`
        );
    },
};