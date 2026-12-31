"use client";
import { useId, useRef, type CSSProperties } from "react";
import {
  ArrowUpRight,
  X,
  Wallet,
  CircleCheck,
  CircleAlert,
  CreditCard,
  QrCode,
  Receipt,
  Percent,
  Store,
  MapPin,
  ArrowLeftRight,
  type LucideIcon,
} from "lucide-react";
import { decimal, format, isMoney } from "@/lib/format";
import { labels, metricHelp } from "@/lib/screens";
import type { Row, Value } from "@/lib/types";
export function MetricCard({
  metric,
  value,
  scope,
  onSelect,
  label,
  action,
  description,
  comparison,
  daily,
  showScope = false,
}: {
  metric: string;
  daily?: Row[];
  value: Value | undefined;
  scope: string;
  onSelect?: () => void;
  label?: string;
  description?: string;
  comparison?: string;
  showScope?: boolean;
  action?: { label: string; onClick: () => void };
}) {
  const ref = useRef<HTMLDialogElement>(null);
  const titleId = useId();
  const Icon = icons[metric] ?? (isMoney(metric) ? Wallet : Receipt);
  const displayValue = format(metric, value);
  const ticket = metric === "avg_ticket" || metric === "avg_ticket_30d";
  const rawValue =
    ticket && value !== null && value !== undefined
      ? decimal(String(value))
      : displayValue;
  return (
    <>
      <button
        type="button"
        aria-haspopup="dialog"
        data-metric={metric}
        className={`metric-card ${/failed|exception|absolute_group/.test(metric) ? "attention" : ""}`}
        onClick={() => {
          onSelect?.();
          ref.current?.showModal();
        }}
      >
        <span className="metric-label">
          <Icon className="metric-symbol" size={17} aria-hidden="true" />
          <span>{label || labels[metric] || metric}</span>
          {isMoney(metric) && <small>VND</small>}
          {daily && <DailyTrend rows={daily} metric={metric} />}
          <ArrowUpRight className="metric-open" size={16} aria-hidden="true" />
        </span>
        <strong
          title={rawValue}
          data-long={displayValue.length > 17}
          style={{ "--value-length": displayValue.length } as CSSProperties}
        >
          {displayValue}
        </strong>
        <span className="metric-action">
          <span>Chi tiết chỉ số →</span>
          {showScope && <small>{scope}</small>}
          {comparison && <small>{comparison}</small>}
        </span>
      </button>
      <dialog
        ref={ref}
        className="metric-dialog"
        aria-labelledby={titleId}
        onClick={(e) => {
          if (e.target !== ref.current) return;
          const rect = ref.current.getBoundingClientRect();
          if (
            e.clientX < rect.left ||
            e.clientX > rect.right ||
            e.clientY < rect.top ||
            e.clientY > rect.bottom
          )
            ref.current.close();
        }}
      >
        <div className="dialog-heading">
          <h2 id={titleId}>{label || labels[metric] || metric}</h2>
          <button
            className="icon-button"
            aria-label="Đóng chi tiết"
            onClick={() => ref.current?.close()}
          >
            <X />
          </button>
        </div>
        <div className="dialog-value">
          {displayValue} {isMoney(metric) && <small>VND</small>}
        </div>
        {rawValue !== displayValue && (
          <p className="muted">Giá trị chưa làm tròn: {rawValue} VND</p>
        )}
        <p>
          {description ||
            metricHelp[metric] ||
            "Chỉ số theo phạm vi dữ liệu đã công bố."}
        </p>
        <p className="muted">{scope}</p>
        <p className="muted">
          Giá trị tổng lấy từ API, độc lập với trang bảng đang xem. “—” là chưa
          có dữ liệu hoặc chưa đủ kỳ so sánh.
        </p>
        {action && (
          <button
            className="primary"
            type="button"
            onClick={() => {
              ref.current?.close();
              action.onClick();
            }}
          >
            {action.label}
          </button>
        )}
      </dialog>
    </>
  );
}

const icons: Record<string, LucideIcon> = {
  failed_txn_count: CircleAlert,
  exception_count: CircleAlert,
  absolute_group_diff: CircleAlert,
  success_rate: Percent,
  refund_rate: Percent,
  recon_match_rate: Percent,
  growth_pct: Percent,
  pos_txn_count: CreditCard,
  qr_txn_count: QrCode,
  txn_count: CircleCheck,
  regions: MapPin,
  merchants: Store,
  active_store_count: Store,
  refund_amount: ArrowLeftRight,
  refund_count: ArrowLeftRight,
  diff_amount: ArrowLeftRight,
};

// Use numbers only for SVG coordinates. Keep the API decimal strings for display.
function DailyTrend({ rows, metric }: { rows: Row[]; metric: string }) {
  if (rows.length < 2) return null;
  const values: number[] = [];
  let previous = 0;
  for (const row of rows) {
    const raw = row[metric];
    const date = Date.parse(String(row.txn_date));
    if (
      (typeof raw !== "number" && typeof raw !== "string") ||
      String(raw).trim() === "" ||
      !Number.isFinite(Number(raw)) ||
      !Number.isFinite(date) ||
      (values.length && date - previous !== 86400000)
    )
      return null;
    previous = date;
    values.push(Number(raw));
  }
  const low = Math.min(...values),
    range = Math.max(...values) - low;
  const points = values
    .map((v, i) =>
      [
        1 + (70 * i) / (values.length - 1),
        range ? 21 - 18 * ((v - low) / range) : 12,
      ].join(","),
    )
    .join(" ");
  return (
    <svg className="metric-trend" viewBox="0 0 72 24" aria-hidden="true">
      <title>Xu hướng theo ngày trong kỳ</title>
      <polygon
        points={`1,24 ${points} 71,24`}
        fill="currentColor"
        opacity=".12"
      />
      <polyline
        points={points}
        stroke="currentColor"
        fill="none"
        strokeWidth="1.7"
        strokeLinejoin="round"
        strokeLinecap="round"
      />
    </svg>
  );
}
