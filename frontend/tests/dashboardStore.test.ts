import { describe, expect, it } from "vitest";
import { DashboardStore } from "@/lib/dashboardStore";
import { fakeSource, sampleSnapshot } from "./fakes";

describe("DashboardStore", () => {
  it("falls back to the simulator while offline and returns when the backend does", async () => {
    const live = fakeSource();
    const simulated = fakeSource();
    const store = new DashboardStore(live.source, simulated.source);
    store.start();
    expect(store.getState().connection).toBe("connecting");

    live.listener().onOffline!();
    simulated.listener().onSnapshot(sampleSnapshot());
    expect(store.getState().connection).toBe("simulated");
    expect(store.source).toBe(simulated.source);

    live.listener().onSnapshot(sampleSnapshot());
    expect(store.getState()).toMatchObject({ connection: "live", history: [{ processed: 42 }] });
    expect(store.source).toBe(live.source);
    expect(simulated.source.stop).toHaveBeenCalled();
  });

  it("reloads dead letters only when their counts change", async () => {
    const live = fakeSource();
    const store = new DashboardStore(live.source, fakeSource().source);
    store.start();

    live.listener().onSnapshot(sampleSnapshot());
    live.listener().onSnapshot(sampleSnapshot());
    live.listener().onSnapshot({ ...sampleSnapshot(), dlqSize: 2 });

    expect(live.source.deadLetters).toHaveBeenCalledTimes(2);
  });
});
