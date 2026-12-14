import { beforeEach, describe, expect, it } from "vitest";
import { SimulatedSource } from "@/lib/sources/simulated";
import { RateLimitedError } from "@/lib/sources/types";

let now: number;
let simulated: SimulatedSource;

/** Deterministic pseudo-random numbers. */
function seeded(seed = 1) {
  return () => (seed = (seed * 48271) % 2147483647) / 2147483647;
}

function advance(seconds: number) {
  for (let i = 0; i < seconds; i++) {
    now += 1_000;
    simulated.tick();
  }
}

beforeEach(() => {
  now = 1_000_000;
  simulated = new SimulatedSource({ now: () => now, random: seeded(), trafficPerSecond: 0 });
});

describe("SimulatedSource", () => {
  it("drains a burst and drops the duplicates", async () => {
    await expect(simulated.burst(500)).resolves.toEqual({ published: 500, duplicates: 25 });
    expect(simulated.snapshot().partitions.reduce((sum, p) => sum + p.lag, 0)).toBe(525);

    advance(15);

    const snapshot = simulated.snapshot();
    expect(snapshot.totals).toMatchObject({ accepted: 500, processed: 500, consumerDuplicates: 25 });
    expect(snapshot.partitions.every((p) => p.lag === 0)).toBe(true);
    expect(snapshot.latencyMs.p95).toBeGreaterThanOrEqual(snapshot.latencyMs.p50);
  });

  it("retries a failing message before dead-lettering it", async () => {
    await simulated.poison("failing", 1);
    advance(2);
    expect(simulated.snapshot().dlqSize).toBe(0);

    advance(4);

    expect(simulated.snapshot().totals).toMatchObject({ retried: 3, deadLettered: 1 });
    const { items } = await simulated.deadLetters(10);
    expect(items[0]).toMatchObject({ attempts: 4, reason: "PoisonOrderException" });
    expect(simulated.snapshot().recentSpans.some((s) => s.status === "ERROR")).toBe(true);
  });

  it("dead-letters a malformed message at once", async () => {
    await simulated.poison("malformed", 1);
    advance(1);

    const { total, items } = await simulated.deadLetters(10);
    expect(total).toBe(1);
    expect(items[0]).toMatchObject({ attempts: 1, orderId: null, reason: "InvalidOrderException" });
    expect(simulated.snapshot().totals.retried).toBe(0);
  });

  it("opens the circuit breaker under latency, defers, and recovers", async () => {
    await simulated.latency(2000, 30);
    await simulated.burst(500);
    const states = new Set<string>();
    for (let i = 0; i < 20; i++) {
      advance(1);
      simulated.snapshot().consumers.forEach((c) => states.add(c.circuitBreaker));
    }
    expect(states).toContain("OPEN");
    expect(simulated.snapshot().totals.deferred).toBeGreaterThan(0);

    await simulated.latency(0, 0);
    await simulated.burst(100);
    advance(15);

    expect(simulated.snapshot().latencyInjection.active).toBe(false);
    expect(simulated.snapshot().consumers.map((c) => c.circuitBreaker)).toEqual(["CLOSED", "CLOSED"]);
  });

  it("limits orders to 25 per 10 seconds", async () => {
    await expect(simulated.sendOrders(40)).resolves.toEqual({ accepted: 25, rateLimited: 15 });
    now += 10_000;
    await expect(simulated.sendOrders(1)).resolves.toEqual({ accepted: 1, rateLimited: 0 });
  });

  it("limits scenario triggers separately", async () => {
    for (let i = 0; i < 10; i++) await simulated.poison("malformed", 1);
    await expect(simulated.burst(1)).rejects.toThrow(RateLimitedError);
  });
});
