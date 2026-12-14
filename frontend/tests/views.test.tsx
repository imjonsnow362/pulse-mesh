import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it } from "vitest";
import { ControlPanel } from "@/components/ControlPanel";
import { DlqTable } from "@/components/DlqTable";
import { StatusBadge } from "@/components/StatusBadge";
import { buildTopology } from "@/lib/topology";
import { groupTraces } from "@/lib/traces";
import { fakeSource, sampleSnapshot } from "./fakes";

afterEach(cleanup);

describe("StatusBadge", () => {
  it.each([
    ["live", "Live"],
    ["simulated", "Simulated"],
  ] as const)("names the %s state", (connection, label) => {
    render(<StatusBadge connection={connection} />);
    expect(screen.getByRole("status").textContent).toContain(label);
  });
});

describe("ControlPanel", () => {
  it("drives the source and reports the outcome", async () => {
    const { source } = fakeSource();
    render(<ControlPanel snapshot={sampleSnapshot()} source={() => source} />);

    fireEvent.click(screen.getByText("Send 500-event burst"));
    await screen.findByText(/Published 500 orders/);
    fireEvent.change(screen.getByLabelText("Poison type"), { target: { value: "malformed" } });
    fireEvent.click(screen.getByText("Inject poison pill"));
    await screen.findByText(/Published one malformed/);
    fireEvent.click(screen.getByText("Inject latency"));
    await screen.findByText(/Slowing payments/);
    fireEvent.click(screen.getByText("Test rate limiter"));
    await screen.findByText(/40 accepted/);

    expect(source.burst).toHaveBeenCalledWith(500);
    expect(source.poison).toHaveBeenCalledWith("malformed", 1);
    expect(source.latency).toHaveBeenCalledWith(2000, 30);
  });
});

describe("DlqTable", () => {
  it("shows a payload on demand", () => {
    const letter = {
      id: 1,
      orderId: null,
      partition: 2,
      reason: "InvalidOrderException",
      error: "Payload is not a valid order",
      attempts: 1,
      payload: "{broken",
      failedAt: "2026-12-14T10:00:00Z",
    };
    render(<DlqTable dlq={{ total: 1, items: [letter] }} />);
    expect(screen.queryByText("{broken")).toBeNull();

    fireEvent.click(screen.getByText("Payload"));

    expect(screen.getByText("{broken")).toBeTruthy();
    expect(screen.getByText("unreadable")).toBeTruthy();
  });
});

describe("buildTopology", () => {
  it("links each partition to its owner and every consumer to both sinks", () => {
    const { nodes, edges } = buildTopology(sampleSnapshot());
    const ids = edges.map((e) => e.id);

    expect(nodes.filter((n) => n.id.startsWith("partition-"))).toHaveLength(6);
    expect(ids).toContain("partition-0>consumer-node-consumer-a1b2");
    // Partition 5 has no owner in the sample.
    expect(ids.some((id) => id.startsWith("partition-5>"))).toBe(false);
    expect(ids).toContain("consumer-node-consumer-c3d4>dlq");
    expect(ids).toContain("consumer-node-consumer-c3d4>postgres");
    expect(nodes.find((n) => n.id === "consumer-node-consumer-a1b2")?.data.tone).toBe("critical");
  });
});

describe("groupTraces", () => {
  it("orders spans within a trace and traces by recency", () => {
    const span = sampleSnapshot().recentSpans[0];
    const later = { ...span, traceId: "b", spanId: "2", startTime: "2026-12-14T10:00:05Z", status: "ERROR" as const };
    const child = { ...later, spanId: "3", startTime: "2026-12-14T10:00:05.010Z" };

    const traces = groupTraces([child, span, later], 5);

    expect(traces.map((t) => t.traceId)).toEqual(["b", span.traceId]);
    expect(traces[0]).toMatchObject({ failed: true, durationMs: 22.5 });
    expect(traces[0].spans.map((s) => s.spanId)).toEqual(["2", "3"]);
  });
});
