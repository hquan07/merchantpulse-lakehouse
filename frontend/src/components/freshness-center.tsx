"use client";
import { Activity, RefreshCw, X } from "lucide-react";
import Link from "next/link";
import { useId, useRef, useState } from "react";
import { useQuery } from "@/lib/api";
import { localTimestamp, TIME_ZONE } from "@/lib/format";
import type { Freshness, RealtimeDashboard } from "@/lib/types";

type BatchFreshness = {
  status: "complete" | "partial" | "unavailable";
  checked_at: string;
  freshness: Freshness[];
  coverage: {
    first_day: string | null;
    last_day: string | null;
    expected_days: number | null;
    complete_days: number;
    reported_days: number;
  };
};
type InsightsFreshness = {
  status: "historical" | "available" | "stale" | "unavailable";
  run_id: string | null;
  data_date?: string;
  published_at?: string;
  checked_at?: string;
  model_version?: string;
};
const statusLabel: Record<string, string> = {
  complete: "Đủ coverage",
  partial: "Thiếu coverage hoặc snapshot",
  fresh: "Mới",
  stale: "Đã cũ",
  historical: "Đã công bố",
  available: "Đã công bố",
  unavailable: "Không khả dụng",
};

function SourceCard({
  title,
  status,
  busy,
  error,
  children,
}: {
  title: string;
  status?: string;
  busy: boolean;
  error?: string;
  children: React.ReactNode;
}) {
  return (
    <section
      className="freshness-source-card"
      aria-label={title}
      aria-busy={busy}
    >
      <div className="freshness-source-heading">
        <h3>{title}</h3>
        <span
          className="freshness-state"
          data-state={busy ? "loading" : error ? "unavailable" : status}
        >
          {busy
            ? "Đang kiểm tra"
            : error
              ? "Không khả dụng"
              : statusLabel[status || "unavailable"] || "Chưa xác định"}
        </span>
      </div>
      {error ? (
        <p role="status">Không đọc được nguồn. {error}</p>
      ) : busy ? (
        <p>Đang đọc trạng thái nguồn…</p>
      ) : (
        children
      )}
    </section>
  );
}
function Detail({ label, value }: { label: string; value: string | number }) {
  return (
    <div>
      <dt>{label}</dt>
      <dd>{value}</dd>
    </div>
  );
}

export function FreshnessCenter() {
  const ref = useRef<HTMLDialogElement>(null);
  const titleId = useId();
  const [started, setStarted] = useState(false);
  const [refresh, setRefresh] = useState(0);
  const batch = useQuery<BatchFreshness>(
    started ? "/api/freshness/batch" : null,
    refresh,
  );
  const cdc = useQuery<RealtimeDashboard>(
    started ? "/api/dashboard/realtime?window_minutes=15" : null,
    refresh,
  );
  const insights = useQuery<InsightsFreshness>(
    started ? "/api/insights/metadata" : null,
    refresh,
  );
  const coverage = batch.data?.coverage;
  const gold = batch.data?.freshness || [];
  return (
    <>
      <button
        type="button"
        className="freshness-trigger"
        aria-haspopup="dialog"
        onClick={() => {
          setStarted(true);
          ref.current?.showModal();
        }}
      >
        <Activity size={16} aria-hidden="true" />
        <span>Độ mới dữ liệu</span>
      </button>
      <dialog
        className="freshness-center-dialog"
        ref={ref}
        aria-labelledby={titleId}
        onClick={(event) => {
          if (event.target === ref.current) ref.current?.close();
        }}
      >
        <div className="dialog-heading">
          <h2 id={titleId}>Độ mới dữ liệu</h2>
          <button
            className="icon-button"
            aria-label="Đóng độ mới dữ liệu"
            onClick={() => ref.current?.close()}
          >
            <X size={20} />
          </button>
        </div>
        <div className="freshness-center-intro">
          <p>Trạng thái nguồn đã công bố · {TIME_ZONE}</p>
          <button
            onClick={() => setRefresh((n) => n + 1)}
            disabled={batch.loading || cdc.loading || insights.loading}
          >
            <RefreshCw size={14} /> Kiểm tra lại
          </button>
        </div>
        <SourceCard
          title="Batch Gold"
          status={batch.data?.status}
          busy={batch.loading}
          error={batch.error}
        >
          {batch.data && coverage && (
            <>
              <dl className="freshness-details">
                <Detail
                  label="Phạm vi ngày có báo cáo"
                  value={
                    coverage.first_day && coverage.last_day
                      ? `${coverage.first_day} → ${coverage.last_day}`
                      : "—"
                  }
                />
                <Detail
                  label="Coverage ngày"
                  value={
                    coverage.expected_days
                      ? `${coverage.complete_days}/${coverage.expected_days} ngày đủ`
                      : "—"
                  }
                />
                <Detail
                  label="Lần kiểm tra"
                  value={localTimestamp(batch.data.checked_at)}
                />
              </dl>
              {coverage.expected_days &&
              coverage.complete_days < coverage.expected_days ? (
                <p className="freshness-note">
                  Còn {coverage.expected_days - coverage.complete_days} ngày
                  thiếu coverage hoặc báo cáo trong khoảng này. Xem coverage
                  theo kỳ tại báo cáo.
                </p>
              ) : null}
              <details>
                <summary>Mốc commit từng bảng Gold</summary>
                <dl className="freshness-details">
                  {gold.map((row) => (
                    <Detail
                      key={row.table_name}
                      label={row.table_name}
                      value={localTimestamp(row.gold_updated_at)}
                    />
                  ))}
                </dl>
              </details>
              <p className="freshness-note">
                Commit Iceberg và ngày báo cáo là hai mốc riêng. Chưa có lịch
                SLA để tính độ trễ batch.
              </p>
              <Link
                href="/overview"
                prefetch={false}
                onClick={() => ref.current?.close()}
              >
                Xem báo cáo Gold →
              </Link>
            </>
          )}
        </SourceCard>
        <SourceCard
          title="CDC · cửa sổ 15 phút"
          status={cdc.data?.status}
          busy={cdc.loading}
          error={cdc.error}
        >
          {cdc.data && (
            <>
              <dl className="freshness-details">
                <Detail
                  label="Watermark nguồn"
                  value={localTimestamp(cdc.data.source_watermark_at)}
                />
                <Detail
                  label="Projection công bố"
                  value={localTimestamp(cdc.data.projection_updated_at)}
                />
                <Detail
                  label="Sự kiện gần nhất"
                  value={localTimestamp(cdc.data.latest_event_at)}
                />
                <Detail
                  label="Lần kiểm tra"
                  value={localTimestamp(cdc.data.generated_at)}
                />
                <Detail
                  label="Tuổi watermark"
                  value={
                    cdc.data.lag_seconds == null
                      ? "—"
                      : `${cdc.data.lag_seconds} giây · ngưỡng ${cdc.data.freshness_threshold_seconds ?? "—"} giây`
                  }
                />
              </dl>
              {cdc.data.message && (
                <p className="freshness-note">{cdc.data.message}</p>
              )}
              {cdc.data.status !== "fresh" && (
                <p>Kiểm tra phiên CDC và watermark trước khi đọc KPI.</p>
              )}
              <Link
                href="/overview?source=cdc&window_minutes=15"
                prefetch={false}
                onClick={() => ref.current?.close()}
              >
                Xem trạng thái và phân tích CDC →
              </Link>
            </>
          )}
        </SourceCard>
        <SourceCard
          title="Insights"
          status={insights.data?.status}
          busy={insights.loading}
          error={insights.error}
        >
          {insights.data?.run_id ? (
            <>
              <dl className="freshness-details">
                <Detail
                  label="Ngày dữ liệu"
                  value={insights.data.data_date || "—"}
                />
                <Detail
                  label="Công bố run"
                  value={localTimestamp(insights.data.published_at)}
                />
                <Detail
                  label="Lần kiểm tra"
                  value={localTimestamp(insights.data.checked_at)}
                />
                <Detail
                  label="Model"
                  value={insights.data.model_version || "—"}
                />
              </dl>
              {insights.data.status === "stale" ? (
                <p>
                  Gold đã thay đổi so với input của run. Kiểm tra readiness và
                  run đã công bố.
                </p>
              ) : (
                <p className="freshness-note">
                  Trạng thái theo snapshot nguồn của run.
                </p>
              )}
            </>
          ) : (
            <p>
              Chưa đọc được run Insights đã công bố. Lần kiểm tra{" "}
              {localTimestamp(insights.data?.checked_at)}.
            </p>
          )}
          <Link
            href="/insights"
            prefetch={false}
            onClick={() => ref.current?.close()}
          >
            Xem Insights →
          </Link>
        </SourceCard>
      </dialog>
    </>
  );
}
