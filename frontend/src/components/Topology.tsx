"use client";

import "@xyflow/react/dist/style.css";
import { Handle, Position, ReactFlow, type NodeProps, type ReactFlowInstance } from "@xyflow/react";
import { useEffect, useMemo, useRef, useState } from "react";
import type { TelemetrySnapshot } from "@/lib/telemetry";
import { buildTopology, type StageNode, type Tone } from "@/lib/topology";

const TONE_BORDER: Record<Tone, string> = {
  neutral: "border-line",
  good: "border-good",
  warning: "border-warning",
  critical: "border-critical",
};

const TONE_DOT: Record<Tone, string> = {
  neutral: "bg-muted",
  good: "bg-good",
  warning: "bg-warning",
  critical: "bg-critical",
};

function Stage({ id, data }: NodeProps<StageNode>) {
  return (
    <div className={`w-44 rounded-md border bg-raised px-3 py-1.5 text-left ${TONE_BORDER[data.tone]}`}>
      {id !== "api" && <Handle type="target" position={Position.Left} />}
      <div className="truncate text-xs font-semibold text-ink">{data.title}</div>
      <div className="truncate text-[11px] text-muted">{data.detail}</div>
      {data.badge && (
        <div className="flex items-center gap-1 text-[11px] text-ink">
          <span aria-hidden className={`size-1.5 rounded-full ${TONE_DOT[data.tone]}`} />
          {data.badge}
        </div>
      )}
      {id !== "postgres" && id !== "dlq" && <Handle type="source" position={Position.Right} />}
    </div>
  );
}

const NODE_TYPES = { stage: Stage };

export function Topology({ snapshot }: { snapshot: TelemetrySnapshot }) {
  const { nodes, edges } = useMemo(() => buildTopology(snapshot), [snapshot]);
  const [flow, setFlow] = useState<ReactFlowInstance<StageNode> | null>(null);
  const container = useRef<HTMLDivElement>(null);
  const shape = nodes.map((n) => n.id).join();

  // Refit when consumers come and go, and when the panel is resized.
  useEffect(() => {
    if (!flow || !container.current) return;
    const fit = () => requestAnimationFrame(() => void flow.fitView({ padding: 0.05 }));
    fit();
    const observer = new ResizeObserver(fit);
    observer.observe(container.current);
    return () => observer.disconnect();
  }, [flow, shape]);

  return (
    <div ref={container} className="h-64 w-full sm:h-[440px]" data-testid="topology">
      <ReactFlow
        nodes={nodes}
        edges={edges}
        nodeTypes={NODE_TYPES}
        onInit={setFlow}
        forceColorMode="dark"
        fitView
        minZoom={0.2}
        nodesDraggable={false}
        nodesConnectable={false}
        elementsSelectable={false}
        zoomOnScroll={false}
        preventScrolling={false}
      />
    </div>
  );
}
