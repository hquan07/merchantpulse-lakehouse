"use client";
import { signalReasons } from "@/lib/screens";
import { useState } from "react";
import Link from "next/link";
import { useQuery } from "@/lib/api";
import type { Row } from "@/lib/types";
import { AlertInvestigation } from "./alert-investigation";
export function MerchantSignals({ merchantId }: { merchantId: string }) {
  const [refresh, setRefresh] = useState(0);
  const [selected, setSelected] = useState<Row>();
  const meta = useQuery<{ run_id?: string }>("/api/insights/metadata", refresh);
  const result = useQuery<{ rows: Row[]; count: number; status: string }>(
    meta.data?.run_id
      ? `/api/insights/alerts?merchant_id=${encodeURIComponent(merchantId)}&run_id=${encodeURIComponent(meta.data.run_id)}&sort=severity&page=1`
      : null,
    refresh,
  );
  return (
    <section className="panel merchant-signals">
      <div className="panel-heading">
        <h2>Cảnh báo liên quan</h2>
        <Link
          href={`/insights?view=alerts&merchant_id=${encodeURIComponent(merchantId)}`}
        >
          Xem tất cả →
        </Link>
      </div>
      {meta.error || result.error ? (
        <p role="alert">
          {meta.error || result.error}
          <button onClick={() => setRefresh((r) => r + 1)}>
            Thử lại cảnh báo
          </button>
        </p>
      ) : meta.loading || result.loading ? (
        <p role="status">Đang tải cảnh báo merchant…</p>
      ) : !meta.data?.run_id || result.data?.status === "unavailable" ? (
        <p className="empty">Chưa có dữ liệu cảnh báo được publish.</p>
      ) : result.data?.rows.length ? (
        <>
          <p className="scope-note">
            Run {meta.data.run_id} · {result.data.count} sự kiện · ưu tiên mức
            cao · tối đa 50 sự kiện đầu.
          </p>
          <ul>
            {result.data.rows.map((r, i) => (
              <li key={i}>
                <button onClick={() => setSelected(r)}>
                  <time>{String(r.data_date)}</time>
                  <span>
                    {signalReasons[String(r.reason)] || String(r.reason)}
                  </span>
                  <span
                    className={`insights-severity insights-severity-${r.severity}`}
                  >
                    {r.severity === "high"
                      ? "Cao"
                      : r.severity === "medium"
                        ? "Trung bình"
                        : "Thấp"}
                  </span>
                  <span>Điều tra →</span>
                </button>
              </li>
            ))}
          </ul>
        </>
      ) : (
        <p className="empty">Chưa có cảnh báo trong run được công bố.</p>
      )}
      {selected && meta.data?.run_id && (
        <AlertInvestigation
          runId={meta.data.run_id}
          alert={{
            ...selected,
            merchant_id: merchantId,
            data_date: String(selected.data_date),
            first_date: selected.first_date
              ? String(selected.first_date)
              : undefined,
            reason: String(selected.reason),
            actual:
              selected.actual == null ? undefined : String(selected.actual),
            baseline:
              selected.baseline == null ? undefined : Number(selected.baseline),
          }}
          onClose={() => setSelected(undefined)}
        />
      )}
    </section>
  );
}
