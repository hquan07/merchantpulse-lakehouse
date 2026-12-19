"use client";
import { useState, type ReactNode } from "react";
import Link from "next/link";
import { SortHeader } from "./sort-header";
import { sortState } from "@/lib/sorting";
import { format, csv } from "@/lib/format";
import { labels } from "@/lib/screens";
import type { Row, Tab } from "@/lib/types";
export function DataTable({
  rows,
  tab,
  title,
  page,
  total,
  onPage,
  onRegion,
  onPos,
  selected,
  sort,
  sortColumns,
  onSort,
  compact = false,
  comparison,
  compareIds,
  onCompare,
}: {
  compact?: boolean;
  comparison?: ReactNode;
  compareIds?: string[];
  onCompare?: (id: string) => void;
  rows: Row[];
  tab: Tab;
  title: string;
  page: number;
  total: number;
  onPage: (page: number) => void;
  onRegion: (row: Row) => void;
  onPos: (id: string) => void;
  selected?: string;
  sort: string;
  sortColumns: string[];
  onSort: (column: string, direction: "asc" | "desc") => void;
}) {
  const state = sortState(sort, sortColumns);
  const [hidden, setHidden] = useState<string[]>([]),
    [exporting, setExporting] = useState(false),
    [exportError, setExportError] = useState("");
  const allKeys = Object.keys(rows[0] || {});
  const [expanded, setExpanded] = useState(false);
  const visibleRows = compact && !expanded ? rows.slice(0, 5) : rows;
  const keys = allKeys.filter((k) => !hidden.includes(k));
  const exportAll = async () => {
    setExporting(true);
    setExportError("");
    try {
      const params = new URLSearchParams(location.search);
      params.delete("source");
      params.delete("live_refresh");
      params.delete("window_minutes");
      params.delete("page");
      const response = await fetch(`/api/dashboard/${tab}/export?${params}`);
      if (!response.ok) {
        const body = await response.json();
        throw Error(body.error || "Xuất dữ liệu thất bại");
      }
      const url = URL.createObjectURL(await response.blob());
      const a = document.createElement("a");
      a.href = url;
      a.download = `merchantpulse-${tab}-all.csv`;
      a.click();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
    } catch (e) {
      setExportError(
        e instanceof Error ? e.message : "Không xuất được dữ liệu",
      );
    } finally {
      setExporting(false);
    }
  };
  const download = () => {
    const url = URL.createObjectURL(
      new Blob([csv(rows)], { type: "text/csv;charset=utf-8" }),
    );
    const a = document.createElement("a");
    a.href = url;
    a.download = `merchantpulse-${tab}-page-${page}.csv`;
    a.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  };
  return (
    <section className="panel">
      <div className="panel-heading">
        <div>
          <div className="table-title">
            <h2>{title}</h2>
            {tab === "overview" && (
              <Link href="/merchants">Xem toàn bộ merchant →</Link>
            )}
          </div>
          <p>
            {total.toLocaleString("vi-VN")} dòng · 25 dòng / trang · Nhấn tiêu
            đề cột số để sắp xếp
          </p>
        </div>
        <div className="table-actions">
          <details className="column-picker">
            <summary>Chọn cột</summary>
            <div className="column-options">
              {allKeys.map((k) => (
                <label key={k}>
                  <input
                    type="checkbox"
                    checked={!hidden.includes(k)}
                    onChange={() =>
                      setHidden(
                        hidden.includes(k)
                          ? hidden.filter((x) => x !== k)
                          : [...hidden, k],
                      )
                    }
                  />
                  {labels[k] || k}
                </label>
              ))}
            </div>
          </details>
          <button onClick={exportAll} disabled={exporting || !rows.length}>
            {exporting ? "Đang xuất…" : "CSV toàn bộ bộ lọc"}
          </button>
          <button onClick={download} disabled={!rows.length}>
            CSV trang này
          </button>
        </div>
      </div>
      {comparison}
      {exportError && <p role="alert">{exportError}</p>}
      {rows.length ? (
        <div className="table-scroll">
          <table
            className={onCompare ? "merchant-ranking-table" : undefined}
            data-identity-visible={keys.includes("merchant_id")}
          >
            <thead>
              <tr>
                {onCompare && <th className="compare-column">So sánh</th>}
                {keys.map((k) => {
                  const label =
                    tab === "pos" && k === "txn_count"
                      ? "GD đối soát"
                      : labels[k] || k;
                  return sortColumns.includes(k) ? (
                    <SortHeader
                      key={k}
                      column={k}
                      label={label}
                      state={state}
                      onSort={onSort}
                    />
                  ) : (
                    <th
                      key={k}
                      className={onCompare ? `merchant-column-${k}` : undefined}
                    >
                      {label}
                    </th>
                  );
                })}
                {["sales", "region"].includes(tab) && <th>Chi tiết</th>}
              </tr>
            </thead>
            <tbody>
              {visibleRows.map((row, i) => (
                <tr
                  key={i}
                  data-selected={selected && row.merchant_id === selected}
                  data-comparing={compareIds?.includes(String(row.merchant_id))}
                >
                  <>
                    {onCompare && (
                      <td className="compare-column">
                        <input
                          type="checkbox"
                          aria-label={`So sánh ${row.merchant_id}`}
                          checked={
                            compareIds?.includes(String(row.merchant_id)) ||
                            false
                          }
                          disabled={
                            !compareIds?.includes(String(row.merchant_id)) &&
                            (compareIds?.length || 0) >= 4
                          }
                          onChange={() => onCompare(String(row.merchant_id))}
                        />
                      </td>
                    )}
                    {keys.map((k) => (
                      <td
                        key={k}
                        className={[
                          sortColumns.includes(k) ? "numeric" : "",
                          onCompare ? `merchant-column-${k}` : "",
                          (k === "growth_pct" || k === "rank_change") &&
                          row[k] !== null &&
                          row[k] !== undefined
                            ? Number(row[k]) < 0
                              ? "negative"
                              : "positive"
                            : "",
                        ]
                          .join(" ")
                          .trim()}
                      >
                        {k === "merchant_id" ? (
                          <Link
                            href={`/merchants/${encodeURIComponent(String(row[k]))}`}
                          >
                            {String(row[k])}
                            {onCompare && keys.includes("merchant_name") && (
                              <span className="merchant-identity-name">
                                {String(row.merchant_name || "")}
                              </span>
                            )}
                          </Link>
                        ) : (
                          format(k, row[k])
                        )}
                      </td>
                    ))}
                    {["sales", "region"].includes(tab) && (
                      <td>
                        {tab === "sales" ? (
                          <button
                            className="text-button"
                            onClick={() => onPos(String(row.merchant_id))}
                          >
                            Đối soát POS →
                          </button>
                        ) : row.geo_level === "PROVINCE" ? (
                          <button
                            className="text-button"
                            onClick={() => onRegion(row)}
                          >
                            Xem quận / huyện →
                          </button>
                        ) : null}
                      </td>
                    )}
                  </>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : (
        <p className="empty">Không có dữ liệu phù hợp. Hãy đổi bộ lọc.</p>
      )}
      {compact && rows.length > 5 && (
        <button
          className="table-expand"
          onClick={() => setExpanded((value) => !value)}
        >
          {expanded ? "Thu gọn top merchant" : "Xem thêm merchant trên trang"}
        </button>
      )}
      <div className="pagination">
        <span>
          Trang {page} / {Math.max(1, Math.ceil(total / 25))}
        </span>
        <div>
          <button disabled={page <= 1} onClick={() => onPage(page - 1)}>
            ← Trước
          </button>
          <button
            disabled={page * 25 >= total || page >= 2000}
            onClick={() => onPage(page + 1)}
          >
            Sau →
          </button>
        </div>
      </div>
    </section>
  );
}
