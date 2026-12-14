import type { DlqPage, TelemetrySnapshot } from "@/lib/telemetry";

export type PoisonType = "failing" | "malformed";

export class RateLimitedError extends Error {
  constructor(readonly retryAfterSeconds: number) {
    super(`Rate limited: try again in ${retryAfterSeconds} s`);
    this.name = "RateLimitedError";
  }
}

export interface SourceListener {
  onSnapshot(snapshot: TelemetrySnapshot): void;
  /** The source cannot currently deliver snapshots. */
  onOffline?(): void;
}

/** What the dashboard needs from a backend, real or simulated. */
export interface TelemetrySource {
  start(listener: SourceListener): void;
  stop(): void;
  burst(count: number): Promise<{ published: number; duplicates: number }>;
  poison(type: PoisonType, count: number): Promise<void>;
  /** A delay or duration of 0 stops the injection. */
  latency(delayMs: number, durationSeconds: number): Promise<void>;
  /** Places orders one by one, so the per-client rate limiter applies. */
  sendOrders(count: number): Promise<{ accepted: number; rateLimited: number }>;
  deadLetters(limit: number): Promise<DlqPage>;
}
