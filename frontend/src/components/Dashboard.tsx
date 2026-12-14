"use client";

import { useCallback, useEffect, useState, useSyncExternalStore } from "react";
import { DashboardStore, INITIAL_STATE } from "@/lib/dashboardStore";
import { LiveSseSource, resolveApiUrl } from "@/lib/sources/live";
import { SimulatedSource } from "@/lib/sources/simulated";
import { ControlPanel } from "./ControlPanel";
import { DlqTable } from "./DlqTable";
import { MetricCards } from "./MetricCards";
import { Panel } from "./Panel";
import { StatusBadge } from "./StatusBadge";
import { ThroughputChart } from "./ThroughputChart";
import { Topology } from "./Topology";
import { TracePanel } from "./TracePanel";

// Next.js inlines this at build time, so it must be written out in full.
const API_URL = resolveApiUrl(process.env.NEXT_PUBLIC_API_URL);

export function Dashboard() {
  const [store] = useState(() => new DashboardStore(new LiveSseSource(API_URL), new SimulatedSource()));
  const { connection, snapshot, history, dlq } = useSyncExternalStore(
    store.subscribe,
    store.getState,
    () => INITIAL_STATE,
  );
  const source = useCallback(() => store.source, [store]);

  useEffect(() => {
    store.start();
    return () => store.stop();
  }, [store]);

  return (
    <main className="mx-auto max-w-[1600px] space-y-4 p-4 md:p-6">
      <header className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold">PulseStream</h1>
          <p className="text-xs text-muted">Real-time distributed order processing · backend {API_URL}</p>
        </div>
        <StatusBadge connection={connection} />
      </header>

      {snapshot && <MetricCards snapshot={snapshot} />}

      <div className="grid gap-4 xl:grid-cols-[minmax(0,1fr)_22rem]">
        <div className="min-w-0 space-y-4">
          <Panel title="Pipeline topology" aside={snapshot && `${snapshot.mode} mode`}>
            {snapshot ? (
              <Topology snapshot={snapshot} />
            ) : (
              <p className="flex h-64 sm:h-[440px] items-center justify-center text-sm text-muted">Waiting for telemetry…</p>
            )}
          </Panel>
          <ThroughputChart history={history} />
        </div>
        <ControlPanel key={connection} snapshot={snapshot} source={source} />
      </div>

      <div className="grid gap-4 xl:grid-cols-2">
        <DlqTable dlq={dlq} />
        <TracePanel spans={snapshot?.recentSpans ?? []} />
      </div>
    </main>
  );
}
