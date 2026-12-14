"use client";

import { Fragment, useState } from "react";
import type { DlqPage } from "@/lib/telemetry";
import { Panel } from "./Panel";

export function DlqTable({ dlq }: { dlq: DlqPage }) {
  const [open, setOpen] = useState<number | null>(null);

  return (
    <Panel title="Dead-letter queue inspector" aside={`${dlq.total} total, newest first`}>
      {dlq.items.length === 0 ? (
        <p className="text-sm text-muted">No dead letters. Inject a poison pill to create one.</p>
      ) : (
        <div className="max-h-80 overflow-auto">
          <table className="w-full min-w-[640px] text-left text-xs">
            <thead className="sticky top-0 bg-surface text-muted">
              <tr>
                {["Failed at", "Order", "Partition", "Reason", "Attempts", "Error", ""].map((heading) => (
                  <th key={heading} className="py-1 pr-3 font-medium">
                    {heading}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {dlq.items.map((letter) => (
                <Fragment key={letter.id}>
                  <tr className="border-t border-line align-top">
                    <td className="py-1.5 pr-3 whitespace-nowrap tabular-nums">
                      {new Date(letter.failedAt).toLocaleTimeString()}
                    </td>
                    <td className="max-w-40 truncate py-1.5 pr-3 font-mono" title={letter.orderId ?? undefined}>
                      {letter.orderId ?? "unreadable"}
                    </td>
                    <td className="py-1.5 pr-3 tabular-nums">{letter.partition}</td>
                    <td className="py-1.5 pr-3">{letter.reason}</td>
                    <td className="py-1.5 pr-3 tabular-nums">{letter.attempts}</td>
                    <td className="max-w-64 truncate py-1.5 pr-3 text-muted" title={letter.error ?? undefined}>
                      {letter.error}
                    </td>
                    <td className="py-1.5 text-right">
                      <button
                        className="underline"
                        aria-expanded={open === letter.id}
                        onClick={() => setOpen(open === letter.id ? null : letter.id)}
                      >
                        Payload
                      </button>
                    </td>
                  </tr>
                  {open === letter.id && (
                    <tr>
                      <td colSpan={7} className="pb-2">
                        <pre className="rounded bg-raised p-2 font-mono break-all whitespace-pre-wrap">
                          {letter.payload}
                        </pre>
                      </td>
                    </tr>
                  )}
                </Fragment>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </Panel>
  );
}
