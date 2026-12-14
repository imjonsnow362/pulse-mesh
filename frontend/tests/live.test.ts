import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { LiveSseSource, resolveApiUrl } from "@/lib/sources/live";
import { RateLimitedError } from "@/lib/sources/types";
import { FakeEventSource, sampleJson } from "./fakes";

const listener = { onSnapshot: vi.fn(), onOffline: vi.fn() };
let live: LiveSseSource;

beforeEach(() => {
  vi.useFakeTimers();
  vi.clearAllMocks();
  FakeEventSource.instances = [];
  vi.stubGlobal("EventSource", FakeEventSource);
  live = new LiveSseSource("http://api.test");
});

afterEach(() => {
  live.stop();
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

describe("resolveApiUrl", () => {
  it("defaults to localhost and trims a trailing slash", () => {
    expect(resolveApiUrl(undefined)).toBe("http://localhost:8080");
    expect(resolveApiUrl("")).toBe("http://localhost:8080");
    expect(resolveApiUrl("https://api.example.com/")).toBe("https://api.example.com");
  });
});

describe("LiveSseSource", () => {
  it("delivers telemetry events", () => {
    live.start(listener);
    expect(FakeEventSource.latest().url).toBe("http://api.test/api/stream/telemetry");

    FakeEventSource.latest().emit(sampleJson);

    expect(listener.onSnapshot).toHaveBeenCalledWith(expect.objectContaining({ dlqSize: 1 }));
    expect(listener.onOffline).not.toHaveBeenCalled();
  });

  it("reports offline once when nothing arrives", () => {
    live.start(listener);
    vi.advanceTimersByTime(10_000);
    expect(listener.onOffline).toHaveBeenCalledTimes(1);
  });

  it("tolerates a brief reconnect of a working stream", () => {
    live.start(listener);
    FakeEventSource.latest().emit(sampleJson);
    FakeEventSource.latest().fail();
    vi.advanceTimersByTime(2_000);
    expect(listener.onOffline).not.toHaveBeenCalled();
  });

  it("reopens a stream the browser gave up on", () => {
    live.start(listener);
    FakeEventSource.latest().fail(2);
    expect(listener.onOffline).toHaveBeenCalled();

    vi.advanceTimersByTime(5_000);

    expect(FakeEventSource.instances).toHaveLength(2);
  });

  it("turns 429 into a RateLimitedError with the Retry-After delay", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => new Response("{}", { status: 429, headers: { "Retry-After": "7" } })));
    await expect(live.burst(500)).rejects.toEqual(new RateLimitedError(7));
  });

  it("counts accepted and rejected orders", async () => {
    let calls = 0;
    vi.stubGlobal("fetch", vi.fn(async () => new Response("{}", { status: ++calls > 2 ? 429 : 202 })));
    await expect(live.sendOrders(5)).resolves.toEqual({ accepted: 2, rateLimited: 3 });
  });

  it("posts scenario bodies and surfaces problem details", async () => {
    const fetch = vi.fn(async () => new Response('{"detail":"The order could not be published"}', { status: 503 }));
    vi.stubGlobal("fetch", fetch);

    await expect(live.poison("malformed", 1)).rejects.toThrow("The order could not be published");
    expect(fetch).toHaveBeenCalledWith(
      "http://api.test/api/scenarios/poison",
      expect.objectContaining({ method: "POST", body: '{"type":"malformed","count":1}' }),
    );
  });
});
