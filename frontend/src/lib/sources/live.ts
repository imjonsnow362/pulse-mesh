import { parseSnapshot, type DlqPage } from "@/lib/telemetry";
import { RateLimitedError, type PoisonType, type SourceListener, type TelemetrySource } from "./types";

export const DEFAULT_API_URL = "http://localhost:8080";

/** No snapshot for this long means offline. The backend sends one per second. */
const OFFLINE_AFTER_MS = 4_000;
/** A silent connection is replaced after this long. Generous, so a sleeping host can wake up. */
const RECONNECT_AFTER_MS = 30_000;
const RETRY_CLOSED_MS = 5_000;
const CLOSED = 2;

export function resolveApiUrl(configured: string | undefined): string {
  return (configured?.trim() || DEFAULT_API_URL).replace(/\/+$/, "");
}

export class LiveSseSource implements TelemetrySource {
  private events: EventSource | null = null;
  private listener: SourceListener | null = null;
  private watchdog: ReturnType<typeof setInterval> | undefined;
  private connectedAt = 0;
  private lastSnapshotAt = 0;
  private offline = false;

  constructor(private readonly baseUrl: string) {}

  start(listener: SourceListener): void {
    this.stop();
    this.listener = listener;
    this.offline = false;
    this.lastSnapshotAt = Date.now();
    this.connect();
    this.watchdog = setInterval(() => this.check(), 1_000);
  }

  stop(): void {
    clearInterval(this.watchdog);
    this.events?.close();
    this.events = null;
    this.listener = null;
  }

  async burst(count: number) {
    const response = await this.post("/api/scenarios/burst", { count });
    return (await response.json()) as { published: number; duplicates: number };
  }

  async poison(type: PoisonType, count: number): Promise<void> {
    await this.post("/api/scenarios/poison", { type, count });
  }

  async latency(delayMs: number, durationSeconds: number): Promise<void> {
    await this.post("/api/scenarios/latency", { delayMs, durationSeconds });
  }

  async sendOrders(count: number) {
    const results = await Promise.all(
      Array.from({ length: count }, async () => {
        try {
          await this.post("/api/orders", { customerId: "dashboard", amount: 19.99, currency: "USD" });
          return "accepted" as const;
        } catch (error) {
          if (error instanceof RateLimitedError) return "rateLimited" as const;
          throw error;
        }
      }),
    );
    const accepted = results.filter((result) => result === "accepted").length;
    return { accepted, rateLimited: results.length - accepted };
  }

  async deadLetters(limit: number): Promise<DlqPage> {
    const response = await fetch(`${this.baseUrl}/api/dlq?limit=${limit}`);
    if (!response.ok) throw new Error(`Dead letters request failed (${response.status})`);
    return (await response.json()) as DlqPage;
  }

  private connect(): void {
    this.events?.close();
    this.connectedAt = Date.now();
    const events = new EventSource(`${this.baseUrl}/api/stream/telemetry`);
    events.addEventListener("telemetry", (event) => {
      const snapshot = parseSnapshot((event as MessageEvent<string>).data);
      if (!snapshot) return;
      this.lastSnapshotAt = Date.now();
      this.offline = false;
      this.listener?.onSnapshot(snapshot);
    });
    events.onerror = () => {
      // A stream that was working gets until the watchdog to reconnect, to avoid flapping.
      if (events.readyState === CLOSED || Date.now() - this.lastSnapshotAt >= OFFLINE_AFTER_MS) {
        this.goOffline();
      }
    };
    this.events = events;
  }

  private check(): void {
    const now = Date.now();
    if (now - this.lastSnapshotAt >= OFFLINE_AFTER_MS) this.goOffline();
    const silentFor = now - Math.max(this.lastSnapshotAt, this.connectedAt);
    // EventSource gives up for good on an HTTP error response (such as 503), so reopen it.
    const closed = this.events?.readyState === CLOSED && now - this.connectedAt >= RETRY_CLOSED_MS;
    if (closed || silentFor >= RECONNECT_AFTER_MS) this.connect();
  }

  private goOffline(): void {
    if (this.offline) return;
    this.offline = true;
    this.listener?.onOffline?.();
  }

  private async post(path: string, body: unknown): Promise<Response> {
    const response = await fetch(`${this.baseUrl}${path}`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    if (response.status === 429) {
      throw new RateLimitedError(Number(response.headers.get("Retry-After")) || 1);
    }
    if (!response.ok) {
      const problem = (await response.json().catch(() => null)) as { detail?: string } | null;
      throw new Error(problem?.detail ?? `Request failed (${response.status})`);
    }
    return response;
  }
}
