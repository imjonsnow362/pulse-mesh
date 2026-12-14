import {
  COUNTERS,
  PARTITION_COUNT,
  SCHEMA_VERSION,
  type BreakerState,
  type CounterKey,
  type DeadLetter,
  type DlqPage,
  type SpanRecord,
  type TelemetrySnapshot,
} from "@/lib/telemetry";
import { RateLimitedError, type PoisonType, type SourceListener, type TelemetrySource } from "./types";

// Same limits and timings as backend/common/src/main/resources/pulsestream-defaults.yml.
const ORDER_LIMIT = 25;
const SCENARIO_LIMIT = 10;
const WINDOW_MS = 10_000;
const BASE_DELAY_MS = 5;
const RETRY_INITIAL_MS = 500;
const MAX_ATTEMPTS = 4;
const SLOW_CALL_MS = 1_000;
const BREAKER_OPEN_MS = 5_000;
/** Everything a consumer does around the payment call. */
const OVERHEAD_MS = 35;
const SPANS_KEPT = 100;
const DEAD_LETTERS_KEPT = 200;

interface Message {
  id: string;
  createdAt: number;
  poison: PoisonType | null;
  attempt: number;
}

interface Consumer {
  id: string;
  partitions: number[];
  breaker: BreakerState;
  openUntil: number;
  /** Outcomes of recent payment calls, true for slow. */
  calls: boolean[];
  processed: number;
}

interface Options {
  now?: () => number;
  random?: () => number;
  /** Background orders per second, so the idle dashboard still moves. */
  trafficPerSecond?: number;
}

/** An in-browser stand-in for the backend, used when no backend is reachable. */
export class SimulatedSource implements TelemetrySource {
  private readonly now: () => number;
  private readonly random: () => number;
  private readonly traffic: number;

  private listener: SourceListener | null = null;
  private timer: ReturnType<typeof setInterval> | undefined;
  private lastTick: number;
  private trafficDue = 0;
  private sequence = 0;

  private readonly totals = Object.fromEntries(COUNTERS.map((c) => [c, 0])) as Record<CounterKey, number>;
  private readonly queues: Message[][] = Array.from({ length: PARTITION_COUNT }, () => []);
  private readonly busyUntil: number[] = new Array<number>(PARTITION_COUNT).fill(0);
  private readonly partitionProcessed: number[] = new Array<number>(PARTITION_COUNT).fill(0);
  private readonly consumers: Consumer[] = [
    consumer("consumer-sim-a", [0, 1, 2]),
    consumer("consumer-sim-b", [3, 4, 5]),
  ];
  private readonly seen = new Set<string>();
  private latencies: { at: number; ms: number }[] = [];
  private spans: SpanRecord[] = [];
  private dead: DeadLetter[] = [];
  private injection = { delayMs: 0, until: 0 };
  private orderHits: number[] = [];
  private scenarioHits: number[] = [];
  private previous: TelemetrySnapshot | null = null;

  constructor(options: Options = {}) {
    this.now = options.now ?? Date.now;
    this.random = options.random ?? Math.random;
    this.traffic = options.trafficPerSecond ?? 3;
    this.lastTick = this.now();
  }

  start(listener: SourceListener): void {
    this.stop();
    this.listener = listener;
    this.lastTick = this.now();
    this.previous = null;
    this.emit();
    this.timer = setInterval(() => this.tick(), 1_000);
  }

  stop(): void {
    clearInterval(this.timer);
    this.listener = null;
  }

  /** Advances the simulation to the current time and publishes a snapshot. */
  tick(): void {
    const now = this.now();
    // A throttled background tab must not replay minutes of work at once.
    const from = Math.max(this.lastTick, now - 5_000);
    this.trafficDue += (this.traffic * (now - from)) / 1_000;
    for (; this.trafficDue >= 1; this.trafficDue--) {
      this.publish(this.message(null, from), this.randomPartition());
      this.totals.accepted++;
    }
    for (let partition = 0; partition < PARTITION_COUNT; partition++) {
      this.consume(partition, from, now);
    }
    this.lastTick = now;
    this.emit();
  }

  async burst(count: number) {
    this.checkScenarioLimit();
    let duplicates = 0;
    for (let i = 1; i <= count; i++) {
      const message = this.message(null, this.now());
      const partition = this.randomPartition();
      this.publish(message, partition);
      // As on the server: every 20th order is sent twice.
      if (i % 20 === 0) {
        this.publish({ ...message }, partition);
        duplicates++;
      }
    }
    this.totals.accepted += count;
    return { published: count, duplicates };
  }

  async poison(type: PoisonType, count: number): Promise<void> {
    this.checkScenarioLimit();
    for (let i = 0; i < count; i++) {
      this.publish(this.message(type, this.now()), this.randomPartition());
    }
    this.totals.accepted += count;
  }

  async latency(delayMs: number, durationSeconds: number): Promise<void> {
    this.checkScenarioLimit();
    this.injection =
      delayMs > 0 && durationSeconds > 0
        ? { delayMs, until: this.now() + durationSeconds * 1_000 }
        : { delayMs: 0, until: 0 };
  }

  async sendOrders(count: number) {
    let accepted = 0;
    for (let i = 0; i < count; i++) {
      if (this.acquire(this.orderHits, ORDER_LIMIT) === 0) {
        this.publish(this.message(null, this.now()), this.randomPartition());
        accepted++;
      }
    }
    this.totals.accepted += accepted;
    this.totals.rateLimited += count - accepted;
    return { accepted, rateLimited: count - accepted };
  }

  async deadLetters(limit: number): Promise<DlqPage> {
    return { total: this.dead.length, items: this.dead.slice(0, limit) };
  }

  snapshot(): TelemetrySnapshot {
    const now = this.now();
    const seconds = this.previous ? (now - Date.parse(this.previous.timestamp)) / 1_000 : 0;
    const rate = (key: CounterKey) =>
      this.previous && seconds > 0
        ? Math.round((Math.max(0, this.totals[key] - this.previous.totals[key]) / seconds) * 10) / 10
        : 0;
    this.latencies = this.latencies.filter((sample) => sample.at >= now - 60_000).slice(-200);
    const sorted = this.latencies.map((sample) => sample.ms).sort((a, b) => a - b);
    const percentile = (p: number) => (sorted.length ? sorted[Math.ceil((p / 100) * sorted.length) - 1] : 0);
    const active = this.injection.until > now;

    return {
      schemaVersion: SCHEMA_VERSION,
      timestamp: new Date(now).toISOString(),
      mode: "distributed",
      totals: { ...this.totals },
      ratesPerSecond: {
        accepted: rate("accepted"),
        processed: rate("processed"),
        rateLimited: rate("rateLimited"),
        deadLettered: rate("deadLettered"),
      },
      latencyMs: { p50: percentile(50), p95: percentile(95) },
      rateLimiter: { limit: ORDER_LIMIT, windowSeconds: WINDOW_MS / 1_000 },
      latencyInjection: {
        active,
        delayMs: active ? this.injection.delayMs : 0,
        remainingSeconds: active ? Math.ceil((this.injection.until - now) / 1_000) : 0,
      },
      partitions: this.queues.map((queue, partition) => ({
        partition,
        lag: queue.length,
        processed: this.partitionProcessed[partition],
        consumerId: this.ownerOf(partition).id,
      })),
      consumers: this.consumers.map((c) => ({
        id: c.id,
        circuitBreaker: c.breaker,
        partitions: [...c.partitions],
        processed: c.processed,
      })),
      dlqSize: this.dead.length,
      recentSpans: [...this.spans],
    };
  }

  private emit(): void {
    this.previous = this.snapshot();
    this.listener?.onSnapshot(this.previous);
  }

  private consume(partition: number, from: number, now: number): void {
    const queue = this.queues[partition];
    const owner = this.ownerOf(partition);
    let cursor = Math.max(this.busyUntil[partition], from);
    let traced = false;

    while (queue.length > 0 && cursor < now) {
      const message = queue[0];
      if (owner.breaker === "OPEN" && cursor >= owner.openUntil) {
        owner.breaker = "HALF_OPEN";
        owner.calls = [];
      }

      if (message.poison) {
        message.attempt++;
        this.trace(message, partition, cursor, 2, "ERROR");
        if (message.poison === "failing" && message.attempt < MAX_ATTEMPTS) {
          // Backoff blocks the partition, as the real error handler does.
          this.totals.retried++;
          cursor += RETRY_INITIAL_MS * 2 ** (message.attempt - 1);
          continue;
        }
        this.deadLetter(message, partition, cursor);
        cursor += 2;
      } else if (this.seen.has(message.id)) {
        this.finish(owner, partition, "consumerDuplicates");
        cursor += 1;
      } else {
        const deferred = owner.breaker === "OPEN";
        const delay = this.injection.until > cursor ? this.injection.delayMs : BASE_DELAY_MS;
        const duration = deferred ? 2 : delay + OVERHEAD_MS;
        if (!traced) {
          this.trace(message, partition, cursor, duration, "OK");
          traced = true;
        }
        cursor += duration;
        if (!deferred) this.recordCall(owner, delay >= SLOW_CALL_MS, cursor);
        this.remember(message.id);
        this.latencies.push({ at: now, ms: Math.max(0, Math.round(cursor - message.createdAt)) });
        this.finish(owner, partition, deferred ? "deferred" : "processed");
      }
      queue.shift();
    }
    this.busyUntil[partition] = cursor;
  }

  /** Count-based breaker: opens when half of the last calls were slow. */
  private recordCall(owner: Consumer, slow: boolean, at: number): void {
    owner.calls.push(slow);
    const halfOpen = owner.breaker === "HALF_OPEN";
    if (owner.calls.length > 10) owner.calls.shift();
    if (owner.calls.length < (halfOpen ? 3 : 5)) return;
    const slowShare = owner.calls.filter(Boolean).length / owner.calls.length;
    if (slowShare >= 0.5) {
      owner.breaker = "OPEN";
      owner.openUntil = at + BREAKER_OPEN_MS;
      owner.calls = [];
    } else if (halfOpen) {
      owner.breaker = "CLOSED";
    }
  }

  private finish(owner: Consumer, partition: number, outcome: CounterKey): void {
    this.totals[outcome]++;
    owner.processed++;
    this.partitionProcessed[partition]++;
  }

  private deadLetter(message: Message, partition: number, at: number): void {
    const malformed = message.poison === "malformed";
    this.dead.unshift({
      id: ++this.sequence,
      orderId: malformed ? null : message.id,
      partition,
      reason: malformed ? "InvalidOrderException" : "PoisonOrderException",
      error: malformed ? "Payload is not a valid order" : `Poison order ${message.id}`,
      attempts: message.attempt,
      payload: malformed
        ? `{"orderId": "${message.id}", not-json`
        : JSON.stringify({
            orderId: message.id,
            customerId: "poison",
            amount: 19.99,
            currency: "USD",
            createdAt: new Date(message.createdAt).toISOString(),
            poison: true,
          }),
      failedAt: new Date(at).toISOString(),
    });
    this.dead.length = Math.min(this.dead.length, DEAD_LETTERS_KEPT);
    this.totals.deadLettered++;
  }

  private trace(message: Message, partition: number, at: number, ms: number, status: SpanRecord["status"]): void {
    const traceId = this.hex(32);
    const span = (
      spanId: string,
      parentSpanId: string | null,
      name: string,
      service: string,
      start: number,
      durationMs: number,
    ): SpanRecord => ({
      traceId,
      spanId,
      parentSpanId,
      name,
      service,
      startTime: new Date(start).toISOString(),
      durationMs: Math.round(durationMs * 10) / 10,
      status: name === "orders receive" ? status : "OK",
    });
    const root = this.hex(16);
    const send = this.hex(16);
    this.spans.unshift(
      span(root, null, "http post /api/orders", "producer-api", message.createdAt, 4 + this.random() * 8),
      span(send, root, "orders send", "producer-api", message.createdAt + 2, 1 + this.random() * 3),
      span(this.hex(16), send, "orders receive", "stream-consumer", Math.max(at, message.createdAt + 4), ms),
    );
    this.spans.length = Math.min(this.spans.length, SPANS_KEPT);
  }

  private publish(message: Message, partition: number): void {
    this.queues[partition].push(message);
  }

  private message(poison: PoisonType | null, createdAt: number): Message {
    return { id: `sim-${this.hex(12)}`, createdAt, poison, attempt: 0 };
  }

  private remember(id: string): void {
    this.seen.add(id);
    if (this.seen.size > 2_000) this.seen.delete(this.seen.values().next().value as string);
  }

  private ownerOf(partition: number): Consumer {
    return this.consumers.find((c) => c.partitions.includes(partition))!;
  }

  private randomPartition(): number {
    return Math.floor(this.random() * PARTITION_COUNT);
  }

  private hex(length: number): string {
    return Array.from({ length }, () => Math.floor(this.random() * 16).toString(16)).join("");
  }

  private checkScenarioLimit(): void {
    const retryAfterMs = this.acquire(this.scenarioHits, SCENARIO_LIMIT);
    if (retryAfterMs > 0) {
      this.totals.rateLimited++;
      throw new RateLimitedError(Math.ceil(retryAfterMs / 1_000));
    }
  }

  /** Sliding window. Returns 0 when allowed, otherwise the milliseconds to wait. */
  private acquire(hits: number[], limit: number): number {
    const now = this.now();
    while (hits.length > 0 && hits[0] <= now - WINDOW_MS) hits.shift();
    if (hits.length < limit) {
      hits.push(now);
      return 0;
    }
    return hits[0] + WINDOW_MS - now;
  }
}

function consumer(id: string, partitions: number[]): Consumer {
  return { id, partitions, breaker: "CLOSED", openUntil: 0, calls: [], processed: 0 };
}
