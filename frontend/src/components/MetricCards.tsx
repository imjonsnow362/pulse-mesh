import type { TelemetrySnapshot } from "@/lib/telemetry";

export function MetricCards({ snapshot }: { snapshot: TelemetrySnapshot }) {
  const { totals, ratesPerSecond: rates, latencyMs } = snapshot;
  const lag = snapshot.partitions.reduce((sum, p) => sum + p.lag, 0);

  const cards = [
    { label: "Accepted", value: totals.accepted, detail: `${rates.accepted}/s` },
    { label: "Processed", value: totals.processed, detail: `${rates.processed}/s` },
    { label: "Latency p95", value: `${latencyMs.p95} ms`, detail: `p50 ${latencyMs.p50} ms` },
    { label: "Consumer lag", value: lag, detail: "messages waiting" },
    { label: "Rate limited", value: totals.rateLimited, detail: `${rates.rateLimited}/s` },
    {
      label: "Duplicates",
      value: totals.apiDuplicates + totals.consumerDuplicates,
      detail: `${totals.apiDuplicates} API · ${totals.consumerDuplicates} consumer`,
    },
    { label: "Retried / deferred", value: `${totals.retried} / ${totals.deferred}`, detail: "deferred: breaker open" },
    { label: "Dead-lettered", value: totals.deadLettered, detail: `${snapshot.dlqSize} in the DLQ` },
  ];

  return (
    <dl className="grid grid-cols-2 gap-3 md:grid-cols-4">
      {cards.map((card) => (
        <div key={card.label} className="rounded-lg border border-line bg-surface p-3">
          <dt className="text-xs text-muted">{card.label}</dt>
          <dd className="text-2xl font-semibold text-ink">{card.value.toLocaleString("en-US")}</dd>
          <dd className="truncate text-xs text-muted">{card.detail}</dd>
        </div>
      ))}
    </dl>
  );
}
