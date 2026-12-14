import type { Edge, Node } from "@xyflow/react";
import type { TelemetrySnapshot } from "@/lib/telemetry";

export type Tone = "neutral" | "good" | "warning" | "critical";

export interface StageData extends Record<string, unknown> {
  title: string;
  detail: string;
  tone: Tone;
  /** Short state word, so tone is never the only signal. */
  badge?: string;
}

export type StageNode = Node<StageData, "stage">;

const COLUMN = { api: 0, redis: 250, partition: 470, consumer: 700, sink: 980 };
const ROW = 66;
const MIDDLE = 2.5 * ROW;

const BREAKER_TONE: Record<string, Tone> = { CLOSED: "good", HALF_OPEN: "warning", OPEN: "critical" };

/** Turns a snapshot into the pipeline graph: API, Redis, partitions, consumers, stores. */
export function buildTopology(snapshot: TelemetrySnapshot): { nodes: StageNode[]; edges: Edge[] } {
  const { totals, ratesPerSecond: rates, consumers, partitions } = snapshot;
  const standalone = snapshot.mode === "standalone";

  const node = (id: string, x: number, y: number, data: StageData): StageNode => ({
    id,
    type: "stage",
    position: { x, y },
    data,
  });
  const edge = (source: string, target: string, animated: boolean, label?: string): Edge => ({
    id: `${source}>${target}`,
    source,
    target,
    animated,
    label,
  });

  const nodes: StageNode[] = [
    node("api", COLUMN.api, MIDDLE, {
      title: "API / Rate Limiter",
      detail: `${rates.accepted}/s in · ${totals.rateLimited} rejected`,
      tone: rates.rateLimited > 0 ? "warning" : "neutral",
      badge: rates.rateLimited > 0 ? "limiting" : undefined,
    }),
    node("redis", COLUMN.redis, MIDDLE, {
      title: standalone ? "Redis (in-memory)" : "Redis",
      detail: "dedup · rate windows",
      tone: "neutral",
    }),
    node("postgres", COLUMN.sink, MIDDLE - ROW, {
      title: standalone ? "PostgreSQL (H2)" : "PostgreSQL",
      detail: `${totals.processed + totals.deferred} orders stored`,
      tone: "neutral",
    }),
    node("dlq", COLUMN.sink, MIDDLE + ROW, {
      title: "Dead-letter queue",
      detail: `${snapshot.dlqSize} held`,
      tone: snapshot.dlqSize > 0 ? "critical" : "neutral",
      badge: snapshot.dlqSize > 0 ? "has failures" : undefined,
    }),
  ];
  const edges: Edge[] = [edge("api", "redis", rates.accepted > 0)];

  for (const p of partitions) {
    const id = `partition-${p.partition}`;
    nodes.push(
      node(id, COLUMN.partition, p.partition * ROW, {
        title: `Partition ${p.partition}`,
        detail: `lag ${p.lag} · done ${p.processed}`,
        tone: p.lag > 50 ? "warning" : "neutral",
        badge: p.lag > 50 ? "backlog" : undefined,
      }),
    );
    edges.push(edge("redis", id, rates.accepted > 0 || p.lag > 0));
    if (p.consumerId) edges.push(edge(id, `consumer-node-${p.consumerId}`, rates.processed > 0 || p.lag > 0));
  }

  // Consumers are spread evenly beside the six partitions.
  const gap = (6 * ROW) / Math.max(1, consumers.length);
  consumers.forEach((c, index) => {
    const id = `consumer-node-${c.id}`;
    nodes.push(
      node(id, COLUMN.consumer, gap * (index + 0.5) - ROW / 2, {
        title: c.id,
        detail: `${c.processed} handled`,
        tone: BREAKER_TONE[c.circuitBreaker] ?? "neutral",
        badge: `breaker ${c.circuitBreaker.toLowerCase().replace("_", "-")}`,
      }),
    );
    edges.push(edge(id, "postgres", rates.processed > 0));
    edges.push(edge(id, "dlq", rates.deadLettered > 0));
  });

  return { nodes, edges };
}
