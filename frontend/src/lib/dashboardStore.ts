import type { DlqPage, TelemetrySnapshot } from "@/lib/telemetry";
import type { TelemetrySource } from "@/lib/sources/types";

export type Connection = "connecting" | "live" | "simulated";

export interface HistoryPoint {
  timestamp: string;
  processed: number;
}

export interface DashboardState {
  connection: Connection;
  snapshot: TelemetrySnapshot | null;
  history: HistoryPoint[];
  dlq: DlqPage;
}

export const INITIAL_STATE: DashboardState = {
  connection: "connecting",
  snapshot: null,
  history: [],
  dlq: { total: 0, items: [] },
};

const HISTORY_POINTS = 60;
const DLQ_LIMIT = 50;

/**
 * Feeds the dashboard from the live source, and from the simulated one while the live one is offline.
 * The live source keeps retrying, so the dashboard returns to it by itself.
 */
export class DashboardStore {
  private state = INITIAL_STATE;
  private readonly listeners = new Set<() => void>();
  private dlqKey = "";

  constructor(
    private readonly live: TelemetrySource,
    private readonly simulated: TelemetrySource,
  ) {}

  /** The source that actions should go to. */
  get source(): TelemetrySource {
    return this.state.connection === "simulated" ? this.simulated : this.live;
  }

  subscribe = (listener: () => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };

  getState = () => this.state;

  start(): void {
    this.live.start({
      onSnapshot: (snapshot) => {
        if (this.state.connection !== "live") {
          this.simulated.stop();
          this.switchTo("live");
        }
        this.receive(snapshot);
      },
      onOffline: () => {
        if (this.state.connection === "simulated") return;
        this.switchTo("simulated");
        this.simulated.start({ onSnapshot: (snapshot) => this.receive(snapshot) });
      },
    });
  }

  stop(): void {
    this.live.stop();
    this.simulated.stop();
    this.switchTo("connecting");
  }

  /** Data from one source says nothing about the other, so it is dropped on a switch. */
  private switchTo(connection: Connection): void {
    this.dlqKey = "";
    this.update({ ...INITIAL_STATE, connection });
  }

  private receive(snapshot: TelemetrySnapshot): void {
    const point = { timestamp: snapshot.timestamp, processed: snapshot.ratesPerSecond.processed };
    this.update({ ...this.state, snapshot, history: [...this.state.history, point].slice(-HISTORY_POINTS) });

    const key = `${snapshot.dlqSize}:${snapshot.totals.deadLettered}`;
    if (key !== this.dlqKey) {
      this.dlqKey = key;
      void this.refreshDlq(key);
    }
  }

  private async refreshDlq(key: string): Promise<void> {
    const connection = this.state.connection;
    try {
      const dlq = await this.source.deadLetters(DLQ_LIMIT);
      if (this.state.connection === connection && this.dlqKey === key) this.update({ ...this.state, dlq });
    } catch {
      // Try again with the next snapshot.
      if (this.dlqKey === key) this.dlqKey = "";
    }
  }

  private update(state: DashboardState): void {
    this.state = state;
    this.listeners.forEach((listener) => listener());
  }
}
