"use client";
import { useId, useRef } from "react";
import { ArrowUpRight, X } from "lucide-react";
import { format, isMoney } from "@/lib/format";
import { labels, metricHelp } from "@/lib/screens";
import type { Value } from "@/lib/types";
export function MetricCard({
  metric,
  value,
  scope,
  onSelect,
  label,
}: {
  metric: string;
  value: Value | undefined;
  scope: string;
  onSelect?: () => void;
  label?: string;
}) {
  const ref = useRef<HTMLDialogElement>(null);
  const titleId = useId();
  return (
    <>
      <button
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
        <strong
          data-long={format(metric, value).length > 20}
          title={format(metric, value)}
        >
          {format(metric, value)}
        </strong>
        <small>
          {isMoney(metric) ? "VND · " : ""}
          {scope}
        </small>
        <span className="metric-action">Chi tiết chỉ số →</span>
      </button>
      <dialog
        ref={ref}
        className="metric-dialog"
        aria-labelledby={titleId}
        onClick={(e) => {
          if (e.target === ref.current) ref.current.close();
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
          {format(metric, value)} {isMoney(metric) && <small>VND</small>}
        </div>
        <p>{metricHelp[metric] || "Chỉ số theo phạm vi dữ liệu đã công bố."}</p>
        <p className="muted">{scope}</p>
        <p className="muted">
          Giá trị tổng lấy từ API, độc lập với trang bảng đang xem. “—” là chưa
          có dữ liệu hoặc chưa đủ kỳ so sánh.
        </p>
      </dialog>
    </>
  );
}
