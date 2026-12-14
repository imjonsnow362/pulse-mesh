/**
 * The telemetry contract. Mirrors backend/common: TelemetrySnapshot, SpanRecord, ConsumerStatus,
 * Counter and DeadLetter. Change both sides in the same commit.
 */

export const SCHEMA_VERSION = 1;
export const PARTITION_COUNT = 6;

export const COUNTERS = [
  "accepted",
  "rateLimited",
  "apiDuplicates",
  "processed",
  "consumerDuplicates",
  "retried",
  "deadLettered",
  "deferred",
] as const;

export type CounterKey = (typeof COUNTERS)[number];
export type BreakerState = "CLOSED" | "OPEN" | "HALF_OPEN" | "DISABLED" | "FORCED_OPEN" | "METRICS_ONLY";

export interface SpanRecord {
  traceId: string;
  spanId: string;
  parentSpanId: string | null;
  name: string;
  service: string;
  startTime: string;
  durationMs: number;
  status: "OK" | "ERROR";
}

export interface ConsumerStatus {
  id: string;
  circuitBreaker: BreakerState;
  partitions: number[];
  processed: number;
}

export interface Partition {
  partition: number;
  lag: number;
  processed: number;
  /** Null while no consumer owns the partition. */
  consumerId: string | null;
}

export interface TelemetrySnapshot {
  schemaVersion: number;
  timestamp: string;
  mode: "standalone" | "distributed";
  totals: Record<CounterKey, number>;
  ratesPerSecond: { accepted: number; processed: number; rateLimited: number; deadLettered: number };
  latencyMs: { p50: number; p95: number };
  rateLimiter: { limit: number; windowSeconds: number };
  latencyInjection: { active: boolean; delayMs: number; remainingSeconds: number };
  partitions: Partition[];
  consumers: ConsumerStatus[];
  dlqSize: number;
  recentSpans: SpanRecord[];
}

export interface DeadLetter {
  id: number;
  orderId: string | null;
  partition: number;
  reason: string;
  error: string | null;
  attempts: number;
  payload: string | null;
  failedAt: string;
}

export interface DlqPage {
  total: number;
  items: DeadLetter[];
}

/** Parses one SSE frame. Returns null for anything this build does not understand. */
export function parseSnapshot(json: string): TelemetrySnapshot | null {
  try {
    const value = JSON.parse(json) as Partial<TelemetrySnapshot> | null;
    const valid =
      value?.schemaVersion === SCHEMA_VERSION &&
      !!value.totals &&
      !!value.ratesPerSecond &&
      !!value.latencyMs &&
      !!value.rateLimiter &&
      !!value.latencyInjection &&
      Array.isArray(value.partitions) &&
      Array.isArray(value.consumers) &&
      Array.isArray(value.recentSpans);
    return valid ? (value as TelemetrySnapshot) : null;
  } catch {
    return null;
  }
}
