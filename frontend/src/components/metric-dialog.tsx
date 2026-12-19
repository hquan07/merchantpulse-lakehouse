"use client";
import { useId, useRef, type CSSProperties } from "react";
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
  showScope = false,
}: {
  metric: string;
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
          <span>{label || labels[metric] || metric}</span>
          {isMoney(metric) && <small>VND</small>}
          <ArrowUpRight size={16} />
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
