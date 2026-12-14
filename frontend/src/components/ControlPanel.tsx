"use client";

import { useState, type ReactNode } from "react";
import type { PoisonType, TelemetrySource } from "@/lib/sources/types";
import type { TelemetrySnapshot } from "@/lib/telemetry";
import { Panel } from "./Panel";

interface Props {
  snapshot: TelemetrySnapshot | null;
  source: () => TelemetrySource;
}

export function ControlPanel({ snapshot, source }: Props) {
  const [busy, setBusy] = useState(false);
  const [result, setResult] = useState<{ text: string; failed: boolean } | null>(null);
  const [poisonType, setPoisonType] = useState<PoisonType>("failing");
  const [delayMs, setDelayMs] = useState(2000);
  const [duration, setDuration] = useState(30);
  const [orders, setOrders] = useState(40);

  const disabled = busy || !snapshot;
  const injection = snapshot?.latencyInjection;

  async function run(action: (target: TelemetrySource) => Promise<string>) {
    setBusy(true);
    try {
      setResult({ text: await action(source()), failed: false });
    } catch (error) {
      setResult({ text: error instanceof Error ? error.message : "Request failed", failed: true });
    } finally {
      setBusy(false);
    }
  }

  return (
    <Panel title="Chaos and load controls">
      <div className="space-y-4">
        <Control label="Load" hint="About 5% of the orders are sent twice.">
          <button
            className="button w-full"
            disabled={disabled}
            onClick={() =>
              run(async (target) => {
                const { published, duplicates } = await target.burst(500);
                return `Published ${published} orders and ${duplicates} duplicates.`;
              })
            }
          >
            Send 500-event burst
          </button>
        </Control>

        <Control label="Poison pill" hint="Failing orders retry, then dead-letter. Malformed ones go straight there.">
          <div className="flex gap-2">
            <select
              aria-label="Poison type"
              className="field min-w-0 flex-1"
              value={poisonType}
              onChange={(event) => setPoisonType(event.target.value as PoisonType)}
            >
              <option value="failing">Failing</option>
              <option value="malformed">Malformed</option>
            </select>
            <button
              className="button"
              disabled={disabled}
              onClick={() =>
                run(async (target) => {
                  await target.poison(poisonType, 1);
                  return `Published one ${poisonType} message.`;
                })
              }
            >
              Inject poison pill
            </button>
          </div>
        </Control>

        <Control
          label="Downstream latency"
          hint={
            injection?.active
              ? `Active: ${injection.delayMs} ms, ${injection.remainingSeconds} s left.`
              : "Over 1,000 ms opens the circuit breaker."
          }
        >
          <label className="flex items-center gap-2 text-xs text-muted">
            <input
              type="range"
              aria-label="Payment delay in milliseconds"
              className="min-w-0 flex-1 accent-series"
              min={100}
              max={5000}
              step={100}
              value={delayMs}
              onChange={(event) => setDelayMs(Number(event.target.value))}
            />
            <span className="w-16 text-right tabular-nums">{delayMs} ms</span>
          </label>
          <div className="flex gap-2">
            <select
              aria-label="Latency duration"
              className="field min-w-0 flex-1"
              value={duration}
              onChange={(event) => setDuration(Number(event.target.value))}
            >
              {[10, 30, 60, 120].map((seconds) => (
                <option key={seconds} value={seconds}>
                  {seconds} s
                </option>
              ))}
            </select>
            <button
              className="button"
              disabled={disabled}
              onClick={() =>
                run(async (target) => {
                  await target.latency(delayMs, duration);
                  return `Slowing payments by ${delayMs} ms for ${duration} s.`;
                })
              }
            >
              Inject latency
            </button>
            <button
              className="button"
              disabled={disabled || !injection?.active}
              onClick={() =>
                run(async (target) => {
                  await target.latency(0, 0);
                  return "Latency injection stopped.";
                })
              }
            >
              Stop
            </button>
          </div>
        </Control>

        <Control
          label="Rate limiter"
          hint={
            snapshot
              ? `Limit: ${snapshot.rateLimiter.limit} orders per ${snapshot.rateLimiter.windowSeconds} s per client.`
              : "Sends orders one by one."
          }
        >
          <div className="flex gap-2">
            <input
              type="number"
              aria-label="Orders to send"
              className="field w-20"
              min={1}
              max={100}
              value={orders}
              onChange={(event) => setOrders(Math.min(100, Math.max(1, Number(event.target.value) || 1)))}
            />
            <button
              className="button flex-1"
              disabled={disabled}
              onClick={() =>
                run(async (target) => {
                  const { accepted, rateLimited } = await target.sendOrders(orders);
                  return `${accepted} accepted, ${rateLimited} rejected with 429.`;
                })
              }
            >
              Test rate limiter
            </button>
          </div>
        </Control>

        <p aria-live="polite" className={`min-h-4 text-xs ${result?.failed ? "text-warning" : "text-muted"}`}>
          {result && `${result.failed ? "⚠ " : "✓ "}${result.text}`}
        </p>
      </div>
    </Panel>
  );
}

function Control({ label, hint, children }: { label: string; hint: string; children: ReactNode }) {
  return (
    <div className="space-y-1.5">
      <h3 className="text-xs font-semibold text-ink">{label}</h3>
      {children}
      <p className="text-[11px] text-muted">{hint}</p>
    </div>
  );
}
