"use client";

import { useState } from "react";
import type { HistoryPoint } from "@/lib/dashboardStore";
import { Panel } from "./Panel";

const WIDTH = 600;
const HEIGHT = 80;
const SLOTS = 60;

/** Processed orders per second over the last minute. */
export function ThroughputChart({ history }: { history: HistoryPoint[] }) {
  const [hover, setHover] = useState<number | null>(null);
  const max = Math.max(10, ...history.map((point) => point.processed));
  const x = (index: number) => ((index + SLOTS - history.length) / (SLOTS - 1)) * WIDTH;
  const y = (value: number) => HEIGHT - (value / max) * (HEIGHT - 4) - 2;
  const line = history.map((point, i) => `${i ? "L" : "M"}${x(i)},${y(point.processed)}`).join(" ");
  const shown = history[hover ?? history.length - 1];

  return (
    <Panel
      title="Processed per second"
      aside={shown && `${shown.processed}/s at ${new Date(shown.timestamp).toLocaleTimeString()}`}
    >
      <svg
        viewBox={`0 0 ${WIDTH} ${HEIGHT}`}
        preserveAspectRatio="none"
        className="h-20 w-full"
        role="img"
        aria-label={`Processed orders per second over the last minute, peak scale ${max}`}
        onPointerLeave={() => setHover(null)}
        onPointerMove={(event) => {
          const box = event.currentTarget.getBoundingClientRect();
          const slot = Math.round(((event.clientX - box.left) / box.width) * (SLOTS - 1));
          const index = slot - (SLOTS - history.length);
          setHover(history.length ? Math.min(history.length - 1, Math.max(0, index)) : null);
        }}
      >
        <line x1="0" x2={WIDTH} y1={HEIGHT - 2} y2={HEIGHT - 2} className="stroke-line" vectorEffect="non-scaling-stroke" />
        <path d={line} fill="none" className="stroke-series" strokeWidth="2" vectorEffect="non-scaling-stroke" />
        {hover !== null && (
          <line x1={x(hover)} x2={x(hover)} y1="0" y2={HEIGHT} className="stroke-muted" vectorEffect="non-scaling-stroke" />
        )}
      </svg>
      <div className="flex justify-between text-[11px] text-muted">
        <span>60 s ago</span>
        <span>scale 0–{max}/s</span>
        <span>now</span>
      </div>
    </Panel>
  );
}
