import type { SpanRecord } from "@/lib/telemetry";
import { groupTraces } from "@/lib/traces";
import { Panel } from "./Panel";

export function TracePanel({ spans }: { spans: SpanRecord[] }) {
  const traces = groupTraces(spans, 6);

  return (
    <Panel title="Recent trace spans" aside="OpenTelemetry, newest first">
      {traces.length === 0 ? (
        <p className="text-sm text-muted">No spans yet. Send some orders.</p>
      ) : (
        <ol className="max-h-96 space-y-3 overflow-auto">
          {traces.map((trace) => (
            <li key={trace.traceId}>
              <div className="flex justify-between gap-2 text-xs">
                <span className="truncate font-mono text-muted">trace {trace.traceId.slice(0, 16)}</span>
                <span className="whitespace-nowrap">
                  {trace.failed && <span className="mr-2 text-critical">✕ error</span>}
                  {trace.durationMs.toFixed(1)} ms
                </span>
              </div>
              <ul>
                {trace.spans.map((span) => (
                  <li key={span.spanId} className="grid grid-cols-[minmax(0,1fr)_35%_4.5rem] items-center gap-2 text-[11px]">
                    <span className="truncate" title={`${span.service}: ${span.name}`}>
                      {span.name} <span className="text-muted">· {span.service}</span>
                    </span>
                    <span aria-hidden className="relative h-1.5 overflow-hidden rounded bg-raised">
                      <span
                        className={`absolute h-full min-w-0.5 rounded ${span.status === "ERROR" ? "bg-critical" : "bg-series"}`}
                        style={{
                          left: `${Math.min(98, (span.offsetMs / trace.durationMs) * 100)}%`,
                          width: `${(span.durationMs / trace.durationMs) * 100}%`,
                        }}
                      />
                    </span>
                    <span className="text-right text-muted tabular-nums">{span.durationMs.toFixed(1)} ms</span>
                  </li>
                ))}
              </ul>
            </li>
          ))}
        </ol>
      )}
    </Panel>
  );
}
