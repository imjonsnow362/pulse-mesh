// @vitest-environment node
import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";
import { SimulatedSource } from "@/lib/sources/simulated";
import { COUNTERS, parseSnapshot, SCHEMA_VERSION, type TelemetrySnapshot } from "@/lib/telemetry";

/** The sample the backend's own contract test verifies against its Java records. */
const sample = readFileSync(
  new URL("../../backend/common/src/main/resources/contract/telemetry.sample.json", import.meta.url),
  "utf8",
);

/** Field names and value types, ignoring values. Arrays are described by their first element. */
function shape(value: unknown): unknown {
  if (Array.isArray(value)) return value.length ? [shape(value[0])] : [];
  if (value === null) return "nullable";
  if (typeof value !== "object") return typeof value;
  return Object.fromEntries(Object.entries(value).map(([key, field]) => [key, shape(field)]));
}

describe("telemetry contract", () => {
  it("parses the backend sample", () => {
    const snapshot = parseSnapshot(sample)!;
    expect(snapshot.schemaVersion).toBe(SCHEMA_VERSION);
    expect(Object.keys(snapshot.totals)).toEqual([...COUNTERS]);
  });

  it("rejects other schema versions and junk", () => {
    expect(parseSnapshot(sample.replace('"schemaVersion": 1', '"schemaVersion": 2'))).toBeNull();
    expect(parseSnapshot("not json")).toBeNull();
    expect(parseSnapshot("{}")).toBeNull();
  });

  it("is produced field for field by the simulator", async () => {
    let now = 1_000_000;
    const simulated = new SimulatedSource({ now: () => now });
    await simulated.burst(20);
    now += 1_000;
    simulated.tick();

    const expected = JSON.parse(sample) as TelemetrySnapshot;
    const actual = simulated.snapshot();
    // Root spans have no parent and a simulated partition always has an owner.
    expected.partitions[0].consumerId = actual.partitions[0].consumerId;
    actual.recentSpans.sort((a) => (a.parentSpanId === null ? -1 : 1));
    expect(shape(actual)).toEqual(shape(expected));
  });
});
