"use client";
import Link from "next/link";
import { useEffect, useState } from "react";
import { format } from "@/lib/format";
import { query } from "@/lib/filters";
import type { Filters, Report, Row } from "@/lib/types";

export function MerchantComparison({
  filters,
  ids,
  onChange,
  rows,
}: {
  filters: Filters;
  rows: Row[];
  ids: string[];
  onChange: (ids: string[]) => void;
}) {
  const [state, setState] = useState<{
    key: string;
    reports?: Report[];
    error?: string;
  }>();
  const [retry, setRetry] = useState(0);
  const [names, setNames] = useState<Record<string, string>>({});
  const rowNames = JSON.stringify(
    Object.fromEntries(
      rows
        .filter((row) => row.merchant_name && row.merchant_id)
        .map((row) => [String(row.merchant_id), String(row.merchant_name)]),
    ),
  );
  useEffect(() => {
    const incoming: Record<string, string> = JSON.parse(rowNames);
    const timer = setTimeout(
      () =>
        setNames((previous) =>
          Object.entries(incoming).every(([id, name]) => previous[id] === name)
            ? previous
            : { ...previous, ...incoming },
        ),
      0,
    );
    return () => clearTimeout(timer);
  }, [rowNames]);
  const identity = (id: string) => (names[id] ? `${names[id]} · ${id}` : id);
  const [restored, setRestored] = useState(false);
  useEffect(() => {
    const timer = setTimeout(() => {
      try {
        const stored = JSON.parse(sessionStorage.getItem("mp-compare") || "[]");
        if (Array.isArray(stored))
          onChange(
            [
              ...new Set(
                stored.filter((id): id is string => typeof id === "string"),
              ),
            ].slice(0, 4),
          );
        const labels = JSON.parse(
          sessionStorage.getItem("mp-compare-names") || "{}",
        );
        if (labels && typeof labels === "object" && !Array.isArray(labels))
          setNames((previous) => ({
            ...Object.fromEntries(
              Object.entries(labels).filter(
                (entry): entry is [string, string] =>
                  typeof entry[1] === "string",
              ),
            ),
            ...previous,
          }));
      } catch {}
      setRestored(true);
    }, 0);
    return () => clearTimeout(timer);
  }, [onChange]);
  const scope = query({
    start: filters.start,
    end: filters.end,
    period_type: filters.period_type,
    ...Object.fromEntries(
      Object.entries(filters).filter(([key]) =>
        ["mcc_code", "province_code", "search"].includes(key),
      ),
    ),
  });
  const key = JSON.stringify([ids, scope, retry]);
  useEffect(() => {
    try {
      if (restored) {
        sessionStorage.setItem("mp-compare", JSON.stringify(ids));
        sessionStorage.setItem(
          "mp-compare-names",
          JSON.stringify(
            Object.fromEntries(
              ids.filter((id) => names[id]).map((id) => [id, names[id]]),
            ),
          ),
        );
      }
    } catch {}
  }, [ids, names, restored]);
  useEffect(() => {
    const missing = ids.filter((id) => !names[id]);
    if (!missing.length) return;
    const controller = new AbortController();
    Promise.all(
      missing.map(async (id) => {
        const response = await fetch(
          `/api/merchant/${encodeURIComponent(id)}`,
          { signal: controller.signal },
        );
        if (!response.ok) return null;
        const data = await response.json();
        const name = data.profile?.[0]?.merchant_name;
        return typeof name === "string" ? ([id, name] as const) : null;
      }),
    )
      .then((values) => {
        if (
          !controller.signal.aborted &&
          values.some((value) => value !== null)
        )
          setNames((previous) => ({
            ...previous,
            ...Object.fromEntries(values.filter((value) => value !== null)),
          }));
      })
      .catch(() => {});
    return () => controller.abort();
  }, [ids, names]);
  useEffect(() => {
    if (ids.length < 2) return;
    const controller = new AbortController();
    Promise.all(
      ids.map(async (id) => {
        const response = await fetch(
          `/api/dashboard/sales?${scope}&merchant_id=${encodeURIComponent(id)}`,
          { signal: controller.signal, cache: "no-store" },
        );
        const report = await response.json();
        if (!response.ok)
          throw Error(report.error || "Không tải được dữ liệu so sánh");
        return report as Report;
      }),
    )
      .then((reports) => {
        if (!controller.signal.aborted) setState({ key, reports });
      })
      .catch((error) => {
        if (!controller.signal.aborted)
          setState({ key, error: String(error.message) });
      });
    return () => controller.abort();
  }, [key, ids, scope]);
  const active = state?.key === key ? state : undefined;
  const reports = active?.reports;
  const consistent = reports?.every(
    (r) =>
      r.filters.start === filters.start &&
      r.filters.end === filters.end &&
      r.filters.period_type === filters.period_type &&
      JSON.stringify(r.freshness) === JSON.stringify(reports[0].freshness),
  );
  return (
    <section className="comparison-panel" aria-label="So sánh merchant">
      <div className="comparison-controls">
        <h3>So sánh merchant · {ids.length}/4</h3>
        <p>
          {ids.length < 2
            ? "Chọn 2–4 merchant trong bảng để so sánh cùng kỳ."
            : `${filters.start} → ${filters.end}`}
        </p>
        {!!ids.length && (
          <button onClick={() => onChange([])}>Bỏ chọn tất cả</button>
        )}
      </div>
      {!!ids.length && (
        <div className="applied-filters">
          {ids.map((id) => (
            <button
              key={id}
              onClick={() => onChange(ids.filter((value) => value !== id))}
              aria-label={`Bỏ so sánh ${id}`}
            >
              {identity(id)} ×
            </button>
          ))}
          {ids.length === 1 && (
            <span>Chọn thêm 1 merchant để xem kết quả.</span>
          )}
        </div>
      )}
      {ids.length >= 2 && !active && (
        <p role="status">Đang tải cùng kỳ báo cáo…</p>
      )}
      {active?.error && (
        <p role="alert">
          {active.error}{" "}
          <button onClick={() => setRetry((r) => r + 1)}>
            Thử lại so sánh
          </button>
        </p>
      )}
      {reports && !consistent && (
        <p role="alert">
          Các kết quả khác phạm vi hoặc phiên dữ liệu.{" "}
          <button onClick={() => setRetry((r) => r + 1)}>
            Tải lại so sánh
          </button>
        </p>
      )}
      {reports && consistent && (
        <div
          className="table-scroll"
          tabIndex={0}
          aria-label="Bảng so sánh merchant"
        >
          <table className="numeric-table">
            <thead>
              <tr>
                <th>Chỉ số</th>
                {ids.map((id) => (
                  <th key={id}>
                    <Link href={`/merchants/${encodeURIComponent(id)}`}>
                      {identity(id)} →
                    </Link>
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {[
                ["revenue", "Doanh thu · VND"],
                ["txn_count", "GD thành công"],
                ["growth_pct", "Tăng trưởng cùng số ngày"],
                ["success_rate", "Tỷ lệ thành công"],
              ].map(([metric, label]) => (
                <tr key={metric}>
                  <th>{label}</th>
                  {reports.map((report, i) => (
                    <td key={ids[i]}>
                      {Number(report.count?.[0]?.total) > 0
                        ? format(
                            metric,
                            metric === "growth_pct"
                              ? report.comparison_coverage?.[0]?.is_complete ===
                                  true &&
                                Number(report.previous?.[0]?.revenue) > 0 &&
                                report.summary[0]?.revenue != null
                                ? Number(report.summary[0].revenue) /
                                    Number(report.previous![0].revenue) -
                                  1
                                : null
                              : report.summary[0]?.[metric],
                          )
                        : "—"}
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
          <p className="scope-note">
            Tăng trưởng so doanh thu với cùng số ngày liền trước kỳ đang chọn.
            “—” biểu thị thiếu dữ liệu hoặc chỉ số chưa được công bố trong phạm
            vi lọc.
          </p>
        </div>
      )}
    </section>
  );
}
