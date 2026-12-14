import type { Connection } from "@/lib/dashboardStore";

const BADGES: Record<Connection, { label: string; hint: string; border: string; dot: string }> = {
  connecting: { label: "Connecting…", hint: "Looking for the backend", border: "border-line", dot: "bg-muted" },
  live: { label: "Live", hint: "Streaming from the backend", border: "border-good", dot: "bg-good rounded-full" },
  simulated: {
    label: "Simulated",
    hint: "Backend offline: data is generated in your browser",
    border: "border-warning",
    dot: "bg-warning rotate-45",
  },
};

export function StatusBadge({ connection }: { connection: Connection }) {
  const badge = BADGES[connection];
  return (
    <div role="status" className="flex flex-wrap items-center gap-2">
      <span className={`flex items-center gap-2 rounded-full border px-3 py-1 text-sm font-semibold ${badge.border}`}>
        <span aria-hidden className={`size-2 ${badge.dot}`} />
        {badge.label}
      </span>
      <span className="text-xs text-muted">{badge.hint}</span>
    </div>
  );
}
