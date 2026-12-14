import type { SpanRecord } from "@/lib/telemetry";

export interface Trace {
  traceId: string;
  startMs: number;
  durationMs: number;
  failed: boolean;
  /** In start order. */
  spans: (SpanRecord & { offsetMs: number })[];
}

/** Groups spans by trace, newest trace first. */
export function groupTraces(spans: SpanRecord[], limit: number): Trace[] {
  const byTrace = new Map<string, SpanRecord[]>();
  for (const span of spans) {
    const group = byTrace.get(span.traceId);
    if (group) group.push(span);
    else byTrace.set(span.traceId, [span]);
  }

  return [...byTrace.entries()]
    .map(([traceId, group]) => {
      const startMs = Math.min(...group.map((s) => Date.parse(s.startTime)));
      const ordered = group
        .map((s) => ({ ...s, offsetMs: Date.parse(s.startTime) - startMs }))
        .sort((a, b) => a.offsetMs - b.offsetMs);
      return {
        traceId,
        startMs,
        durationMs: Math.max(...ordered.map((s) => s.offsetMs + s.durationMs)),
        failed: group.some((s) => s.status === "ERROR"),
        spans: ordered,
      };
    })
    .sort((a, b) => b.startMs - a.startMs)
    .slice(0, limit);
}
