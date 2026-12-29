"use client";
import {
  ArrowDownRight,
  ArrowUpRight,
  BellRing,
  Building2,
  ChevronLeft,
  ChevronRight,
  Layers3,
} from "lucide-react";
import Link from "next/link";
import { decimal } from "@/lib/format";
import type { InsightScope, InsightView } from "@/lib/insights-scope";
import { signalReasons } from "@/lib/screens";
import {
  clusterColor,
  displayDate,
  metricValue,
  number,
  percent,
} from "./insight-format";
import type { Insight } from "./insight-types";
import { exportPage, PAGE_ROWS } from "./use-insight-export";

function ResultRow({
  kind,
  row,
  onOpen,
}: {
  kind: InsightView;
  row: Insight;
  onOpen: (row: Insight) => void;
}) {
  return (
    <tr>
      <td>
        <Link
          className="insights-merchant"
          href={`/merchants/${encodeURIComponent(row.merchant_id)}`}
        >
          <Building2 size={14} />
          {row.merchant_id}
          <ChevronRight size={13} />
        </Link>
      </td>
      <td className="insights-date">{displayDate(row.data_date)}</td>
      <td>
        {kind === "alerts" ? (
          <button
            className="insights-signal text-button"
            onClick={() => onOpen(row)}
          >
            {row.reason?.endsWith("DROP") || row.reason === "ACTIVITY_GAP" ? (
              <ArrowDownRight size={16} />
            ) : (
              <ArrowUpRight size={16} />
            )}{" "}
            {signalReasons[row.reason || ""] || row.reason}
            {(row.duration_days || 0) > 1 && (
              <small> · {row.duration_days} ngày</small>
            )}
          </button>
        ) : (
          <span
            className="insights-cluster-label"
            style={{
              borderLeftColor: clusterColor(row.cluster_id || 0),
            }}
          >
            {row.label}
          </span>
        )}
      </td>
      {kind === "alerts" ? (
        <>
          <td>
            <span
              className={`insights-severity insights-severity-${row.severity}`}
            >
              <i />
              {row.severity === "high"
                ? "Cao"
                : row.severity === "medium"
                  ? "Trung bình"
                  : "Thấp"}
            </span>
          </td>
          <td className="insights-numeric insights-actual">
            {metricValue(row, row.actual)}
          </td>
          <td className="insights-numeric insights-reference">
            {metricValue(row, row.baseline)}
          </td>
          <td className="insights-numeric">
            {number(row.transaction_support)}
          </td>
        </>
      ) : (
        <>
          <td className="insights-numeric insights-actual">
            {row.revenue_30d == null ? "—" : `${decimal(row.revenue_30d)} ₫`}
          </td>
          <td
            className={`insights-numeric ${(row.growth || 0) > 0 ? "positive" : (row.growth || 0) < 0 ? "negative" : ""}`}
          >
            {percent(row.growth)}
          </td>
        </>
      )}
    </tr>
  );
}

export function InsightsTable({
  kind,
  rows,
  scope,
  page,
  total,
  loading,
  exporting,
  exportError,
  onExport,
  onPage,
  onOpen,
}: {
  kind: InsightView;
  rows: Insight[];
  scope: InsightScope;
  page: number;
  total: number;
  loading: boolean;
  exporting: boolean;
  exportError: string;
  onExport: () => void;
  onPage: (page: number) => void;
  onOpen: (row: Insight) => void;
}) {
  const pages = Math.max(1, Math.ceil(total / PAGE_ROWS));
  return (
    <section className="panel insights-results">
      <div className="panel-heading">
        <div>
          <h2>
            {kind === "alerts" ? <BellRing size={17} /> : <Layers3 size={17} />}{" "}
            {kind === "alerts" ? "Danh sách cảnh báo" : "Danh sách merchant"}
            <span className="insights-count">{number(total)}</span>
          </h2>
          <p>
            {displayDate(scope.start)} – {displayDate(scope.end)}
            {scope.mcc ? ` · MCC ${scope.mcc}` : " · Tất cả ngành MCC"}
          </p>
        </div>
        <div className="table-actions">
          <button disabled={exporting} onClick={onExport}>
            {exporting ? "Đang xuất…" : "CSV toàn bộ bộ lọc"}
          </button>
          <button onClick={() => exportPage(kind, rows, page)}>
            Tải CSV trang này
          </button>
        </div>
      </div>
      {exportError && <p role="alert">{exportError}</p>}
      <p className="insights-scroll-hint">Vuốt ngang để xem đầy đủ các cột.</p>
      <div
        className="table-scroll insights-table-scroll"
        tabIndex={0}
        aria-label="Bảng insight có thể cuộn"
      >
        <table className="insights-table">
          <thead>
            <tr>
              <th>Merchant</th>
              <th>Ngày dữ liệu</th>
              <th>{kind === "alerts" ? "Tín hiệu" : "Nhóm hành vi"}</th>
              {kind === "alerts" ? (
                <>
                  <th>Mức cảnh báo</th>
                  <th className="insights-numeric">Thực tế</th>
                  <th className="insights-numeric">Tham chiếu</th>
                  <th className="insights-numeric">Giao dịch hỗ trợ</th>
                </>
              ) : (
                <>
                  <th className="insights-numeric">Doanh thu 30 ngày trước</th>
                  <th className="insights-numeric">Tăng trưởng</th>
                </>
              )}
            </tr>
          </thead>
          <tbody>
            {rows.map((row, i) => (
              <ResultRow
                key={`${row.merchant_id}-${row.data_date}-${i}`}
                kind={kind}
                row={row}
                onOpen={onOpen}
              />
            ))}
          </tbody>
        </table>
      </div>
      <footer className="pagination insights-pagination">
        <span>
          Hiển thị {number((page - 1) * PAGE_ROWS + 1)}–
          {number(Math.min(page * PAGE_ROWS, total))} / {number(total)} kết quả
        </span>
        <div>
          <button
            aria-label="Trang trước"
            disabled={page <= 1 || loading}
            onClick={() => {
              onPage(page - 1);
            }}
          >
            <ChevronLeft size={15} />
          </button>
          <span>
            Trang <strong>{page}</strong> / {pages}
          </span>
          <button
            aria-label="Trang sau"
            disabled={page >= pages || loading}
            onClick={() => {
              onPage(page + 1);
            }}
          >
            <ChevronRight size={15} />
          </button>
        </div>
      </footer>
    </section>
  );
}
