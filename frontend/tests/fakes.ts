import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { vi } from "vitest";
import type { SourceListener, TelemetrySource } from "@/lib/sources/types";
import type { TelemetrySnapshot } from "@/lib/telemetry";

export const sampleJson = readFileSync(
  resolve(process.cwd(), "../backend/common/src/main/resources/contract/telemetry.sample.json"),
  "utf8",
);

export const sampleSnapshot = () => JSON.parse(sampleJson) as TelemetrySnapshot;

export class FakeEventSource {
  static instances: FakeEventSource[] = [];
  static latest = () => FakeEventSource.instances.at(-1)!;

  readyState = 0;
  onerror: (() => void) | null = null;
  private listener: ((event: { data: string }) => void) | null = null;

  constructor(readonly url: string) {
    FakeEventSource.instances.push(this);
  }

  addEventListener(_type: string, listener: (event: { data: string }) => void) {
    this.listener = listener;
  }

  close() {
    this.readyState = 2;
  }

  emit(data: string) {
    this.readyState = 1;
    this.listener?.({ data });
  }

  fail(readyState = 0) {
    this.readyState = readyState;
    this.onerror?.();
  }
}

export function fakeSource() {
  let listener: SourceListener | null = null;
  const source = {
    start: vi.fn((next: SourceListener) => void (listener = next)),
    stop: vi.fn(),
    burst: vi.fn(async (count: number) => ({ published: count, duplicates: 0 })),
    poison: vi.fn(async () => {}),
    latency: vi.fn(async () => {}),
    sendOrders: vi.fn(async (count: number) => ({ accepted: count, rateLimited: 0 })),
    deadLetters: vi.fn(async () => ({ total: 0, items: [] })),
  } satisfies TelemetrySource;
  return { source, listener: () => listener! };
}
