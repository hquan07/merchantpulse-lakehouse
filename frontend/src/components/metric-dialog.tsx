"use client";
import { useId, useRef } from "react";
import { ArrowUpRight, X } from "lucide-react";
import { decimal, format, isMoney } from "@/lib/format";
import { labels, metricHelp } from "@/lib/screens";
import type { Value } from "@/lib/types";
export function MetricCard({
  metric,
  value,
  scope,
  onSelect,
  label,
  action,
  description,
  comparison,
}: {
  metric: string;
  value: Value | undefined;
  scope: string;
  onSelect?: () => void;
  label?: string;
  description?: string;
  comparison?: string;
  action?: { label: string; onClick: () => void };
}) {
  const ref = useRef<HTMLDialogElement>(null);
  const titleId = useId();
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
        className={`metric-card ${/failed|exception|absolute_group/.test(metric) ? "attention" : ""}`}
        onClick={() => {
          onSelect?.();
          ref.current?.showModal();
        }}
      >
        <span className="metric-label">
          {label || labels[metric] || metric}
          <ArrowUpRight size={16} />
        </span>
        <strong data-long={displayValue.length > 20} title={rawValue}>
          {displayValue}
        </strong>
        <small>
          {isMoney(metric) ? "VND · " : ""}
          {scope}
        </small>
        {comparison && <small>{comparison}</small>}
        <span className="metric-action">Chi tiết chỉ số →</span>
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
