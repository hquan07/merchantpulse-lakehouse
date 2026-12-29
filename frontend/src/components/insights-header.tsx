"use client";
import {
  BellRing,
  Building2,
  ChevronDown,
  CircleHelp,
  Layers3,
  RefreshCw,
} from "lucide-react";
import { useEffect, useRef } from "react";
import type { InsightView } from "@/lib/insights-scope";
import { displayDate, number } from "./insight-format";
import type { InsightResult } from "./insight-types";

const views: { id: InsightView; label: string; badge?: string }[] = [
  { id: "alerts", label: "Cảnh báo" },
  { id: "segments", label: "Phân nhóm" },
  { id: "forecasts", label: "Dự báo" },
  { id: "evaluation", label: "Đánh giá model", badge: "ML / DL" },
];

function AnalysisInfo({
  kind,
  metadata,
}: {
  kind: InsightView;
  metadata?: InsightResult;
}) {
  const info = useRef<HTMLDetailsElement>(null);
  useEffect(() => {
    const outside = (event: PointerEvent) => {
      if (info.current && !info.current.contains(event.target as Node))
        info.current.open = false;
    };
    const escape = (event: KeyboardEvent) => {
      if (event.key === "Escape" && info.current?.open) {
        info.current.open = false;
        info.current.querySelector("summary")?.focus();
      }
    };
    document.addEventListener("pointerdown", outside);
    document.addEventListener("keydown", escape);
    return () => {
      document.removeEventListener("pointerdown", outside);
      document.removeEventListener("keydown", escape);
    };
  }, []);
  return (
    <details className="insights-info" ref={info}>
      <summary>
        <CircleHelp size={15} aria-hidden="true" /> Thông tin phân tích{" "}
        <ChevronDown size={14} aria-hidden="true" />
      </summary>
      <div className="insights-info-panel">
        {kind === "alerts" && (
          <section>
            <h2>Cách đọc cảnh báo</h2>
            <p>
              Các tín hiệu cùng loại ở những ngày liên tiếp được gộp thành một
              sự kiện. Cảnh báo giúp chọn merchant cần kiểm tra. Điểm bất thường
              thể hiện mức lệch so với tham chiếu; hiệu quả trên dữ liệu gốc
              chưa có nhãn xác nhận.
            </p>
          </section>
        )}
        {kind === "forecasts" && (
          <section>
            <h2>Cách đọc dự báo</h2>
            <p>
              Dự báo điểm theo snapshot lịch sử. Chưa hiển thị khoảng dự báo vì
              chưa có hiệu chỉnh độ bao phủ phù hợp.
            </p>
          </section>
        )}
        {metadata?.deep_learning && (
          <section>
            <h2>Kết quả thí nghiệm Deep Learning</h2>
            <p>
              Dense Autoencoder{" "}
              {metadata.deep_learning.architecture.join(" → ")} ·{" "}
              {metadata.deep_learning.promoted
                ? "Đạt điều kiện phục vụ"
                : "Giữ ở chế độ thí nghiệm, baseline tiếp tục phục vụ"}
              . Kết quả được đánh giá trên fixture kiểm soát và holdout theo
              thời gian.
            </p>
          </section>
        )}
        <section>
          <h2>Thông tin dữ liệu và phương pháp</h2>
          <p>
            Snapshot {displayDate(metadata?.data_date)} ·{" "}
            <span className="insights-info-version">
              {metadata?.model_version || "Chưa có model"}
            </span>
            . Các số tổng quan áp dụng cho toàn bộ snapshot, bảng dữ liệu áp
            dụng bộ lọc đang chọn.
          </p>
        </section>
      </div>
    </details>
  );
}

export function InsightsHeader({
  merchantId,
  kind,
  metadata,
  loading,
  onRefresh,
}: {
  merchantId?: string;
  kind: InsightView;
  metadata?: InsightResult;
  loading: boolean;
  onRefresh: () => void;
}) {
  return (
    <header className="page-heading insights-heading">
      <div>
        <p className="eyebrow">MERCHANT INTELLIGENCE</p>
        {merchantId ? (
          <h2>Insight merchant</h2>
        ) : (
          <h1>Cảnh báo & phân nhóm merchant</h1>
        )}
        <p>Theo dõi tín hiệu bất thường và khám phá hành vi kinh doanh.</p>
      </div>
      <div className="insights-heading-actions">
        <AnalysisInfo kind={kind} metadata={metadata} />
        <button onClick={onRefresh} disabled={loading}>
          <RefreshCw size={15} className={loading ? "insights-spin" : ""} /> Tải
          lại insight
        </button>
      </div>
    </header>
  );
}

export function InsightsContext({ metadata }: { metadata?: InsightResult }) {
  return (
    <div className="insights-context">
      <span className="insights-status">
        <i /> Dữ liệu mô phỏng
      </span>
      <span>
        Snapshot{" "}
        {metadata?.data_start ? `${displayDate(metadata.data_start)} – ` : ""}
        {displayDate(metadata?.data_date)}
      </span>
      <span>Phân tích theo ngày</span>
    </div>
  );
}

export function InsightsStats({ metadata }: { metadata?: InsightResult }) {
  const counts = (type: string) =>
    metadata?.counts?.find((item) => item.kind === type)?.n;
  return (
    <div className="insights-stats">
      <article className="insights-stat">
        <div className="insights-stat-label">
          <span>Merchant cần kiểm tra</span>
          <Building2 size={18} />
        </div>
        <strong>{number(metadata?.merchants_to_review)}</strong>
        <p>Merchant có ít nhất một tín hiệu trong snapshot</p>
      </article>
      <article className="insights-stat">
        <div className="insights-stat-label">
          <span>Tín hiệu cảnh báo</span>
          <BellRing size={18} />
        </div>
        <strong>{number(counts("anomalies") ?? counts("alerts"))}</strong>
        <p>Tổng tín hiệu theo ngày trong snapshot</p>
      </article>
      <article className="insights-stat">
        <div className="insights-stat-label">
          <span>Merchant đã phân nhóm</span>
          <Layers3 size={18} />
        </div>
        <strong>{number(counts("segments"))}</strong>
        <p>
          {metadata?.segmentation?.groups.length || "—"} nhóm hành vi kinh doanh
        </p>
      </article>
    </div>
  );
}

export function InsightsTabs({
  kind,
  onSelect,
}: {
  kind: InsightView;
  onSelect: (view: InsightView) => void;
}) {
  return (
    <nav className="insights-view-tabs" aria-label="Chế độ phân tích">
      {views.map((view) => (
        <a
          key={view.id}
          href={`/insights?view=${view.id}`}
          aria-current={kind === view.id ? "page" : undefined}
          onClick={(event) => {
            if (
              event.metaKey ||
              event.ctrlKey ||
              event.shiftKey ||
              event.altKey
            )
              return;
            event.preventDefault();
            onSelect(view.id);
          }}
        >
          {view.label}
          {view.badge && <small>{view.badge}</small>}
        </a>
      ))}
    </nav>
  );
}
