"use client";
import { CdcProducer } from "./cdc-producer";

import { useEffect, useState } from "react";
import { RefreshCw } from "lucide-react";
import { useQuery } from "@/lib/api";
import { format } from "@/lib/format";
import type { RealtimeDashboard } from "@/lib/types";
import { Chart } from "./charts";

const REFRESH_MS = 15_000;

function localTime(value: string | null) {
  if (!value) return "—";
  const date = new Date(value);
  return Number.isNaN(date.valueOf())
    ? "—"
    : new Intl.DateTimeFormat("vi-VN", {
        dateStyle: "medium",
        timeStyle: "medium",
        timeZone: "Asia/Ho_Chi_Minh",
      }).format(date);
}

export function RealtimePanel({
  showCharts = true,
}: { showCharts?: boolean } = {}) {
  const [refresh, setRefresh] = useState(0);
  const [autoRefresh, setAutoRefresh] = useState(false);
  const [windowMinutes, setWindowMinutes] = useState(15);
  const request = useQuery<RealtimeDashboard>(
    `/api/dashboard/realtime?window_minutes=${windowMinutes}`,
    refresh,
  );
  const snapshot = request.data;

  useEffect(() => {
    if (!autoRefresh) return;
    const timer = window.setInterval(
      () => setRefresh((value) => value + 1),
      REFRESH_MS,
    );
    return () => window.clearInterval(timer);
  }, [autoRefresh]);

  const badge = snapshot?.status ?? (request.error ? "unavailable" : "loading");
  return (
    <section className="panel realtime-panel" aria-labelledby="realtime-title">
      <div className="panel-heading realtime-heading">
        <div>
          <span className="eyebrow">LUỒNG CDC · SAU CUTOVER</span>
          <h2 id="realtime-title">Giao dịch mới từ CDC</h2>
          <p>
            {snapshot?.scope || "Chỉ dữ liệu sau CDC cutover · cửa sổ 15 phút"}
          </p>
        </div>
        <div className="realtime-controls">
          <label className="realtime-window">
            Cửa sổ CDC
            <select
              aria-label="Cửa sổ CDC"
              value={windowMinutes}
              onChange={(event) => setWindowMinutes(Number(event.target.value))}
            >
              {[5, 15, 60].map((minutes) => (
                <option key={minutes} value={minutes}>
                  {minutes} phút
                </option>
              ))}
            </select>
          </label>
          <span className={`realtime-badge state-${badge}`} role="status">
            {badge === "fresh"
              ? "Mới"
              : badge === "stale"
                ? "Đang cũ"
                : badge === "loading"
                  ? "Đang tải"
                  : "Không khả dụng"}
          </span>
          <button
            type="button"
            onClick={() => setRefresh((value) => value + 1)}
            aria-label="Tải lại giao dịch CDC"
          >
            <RefreshCw size={14} /> Tải lại
          </button>
          <button
            type="button"
            aria-pressed={autoRefresh}
            onClick={() => setAutoRefresh((value) => !value)}
          >
            {autoRefresh ? "Tạm dừng tự làm mới" : "Bật tự làm mới · 15 giây"}
          </button>
        </div>
      </div>

      <CdcProducer producer={snapshot?.producer} />
      {request.loading && (
        <p className="realtime-message" role="status">
          Đang tải tổng hợp CDC…
        </p>
      )}
      {request.error && (
        <div className="feedback error realtime-message" role="alert">
          API realtime không phản hồi: {request.error}
        </div>
      )}
      {snapshot?.status === "unavailable" && (
        <div className="feedback warning realtime-message" role="status">
          {snapshot.message || "Dữ liệu CDC hiện chưa khả dụng."}
        </div>
      )}
      {snapshot?.status !== "unavailable" && snapshot?.data && (
        <>
          {snapshot.status === "stale" && (
            <div className="feedback warning realtime-message" role="status">
              {snapshot.message || "Dữ liệu CDC đã cũ."} Không coi số liệu này
              là trạng thái hiện tại.
            </div>
          )}
          <div className="realtime-metrics">
            <div>
              <span>Giao dịch</span>
              <strong>
                {snapshot.data.transaction_count.toLocaleString("vi-VN")}
              </strong>
            </div>
            <div>
              <span>Tổng amount</span>
              <strong>{format("revenue", snapshot.data.amount_total)} ₫</strong>
            </div>
            <div>
              <span>Thành công</span>
              <strong>
                {snapshot.data.success_count.toLocaleString("vi-VN")}
              </strong>
            </div>
            <div>
              <span>Thất bại</span>
              <strong>
                {snapshot.data.failed_count.toLocaleString("vi-VN")}
              </strong>
            </div>
          </div>
          {snapshot.data.transaction_count === 0 &&
            snapshot.status === "fresh" && (
              <p className="realtime-message" role="status">
                Chưa có giao dịch sau cutover trong cửa sổ này.
              </p>
            )}
          <dl className="realtime-details">
            <div>
              <dt>Cửa sổ event-time · {snapshot.window_minutes} phút</dt>
              <dd>
                {localTime(snapshot.window_start || null)} →{" "}
                {localTime(snapshot.window_end || null)} (không gồm mốc cuối)
              </dd>
            </div>
            <div>
              <dt>Event mới nhất</dt>
              <dd>{localTime(snapshot.latest_event_at)}</dd>
            </div>
            <div>
              <dt>Độ trễ watermark</dt>
              <dd>
                {snapshot.lag_seconds === null
                  ? "—"
                  : `${snapshot.lag_seconds.toLocaleString("vi-VN")} giây`}
              </dd>
            </div>
            <div>
              <dt>Cutover CDC</dt>
              <dd>{localTime(snapshot.cutover_at)}</dd>
            </div>
            <div>
              <dt>Projection cập nhật</dt>
              <dd>{localTime(snapshot.projection_updated_at)}</dd>
            </div>
          </dl>
          {showCharts && <RealtimeCharts snapshot={snapshot} />}
        </>
      )}
      <p className="realtime-footnote">
        Dữ liệu này đứng riêng, không cộng vào KPI Gold/batch. Thời gian hiển
        thị: Asia/Ho_Chi_Minh.
        {autoRefresh
          ? " Tự làm mới đang bật theo yêu cầu."
          : " Tự làm mới đang tắt."}{" "}
        Số liệu thay đổi khi giao dịch mới được xử lý hoặc giao dịch cũ rời cửa
        sổ.
      </p>
    </section>
  );
}

function RealtimeCharts({ snapshot }: { snapshot: RealtimeDashboard }) {
  if (snapshot.series_status !== "available" || !snapshot.series) {
    return (
      <p className="realtime-message" role="status">
        {snapshot.series_message ||
          "Biểu đồ CDC chưa sẵn sàng cho phiên dữ liệu này."}
      </p>
    );
  }
  const rows = snapshot.series.map((point) => ({
    ...point,
    time_bucket: new Intl.DateTimeFormat("vi-VN", {
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
      timeZone: "Asia/Ho_Chi_Minh",
    }).format(new Date(point.bucket_start)),
  }));
  const labels = {
    time_bucket: "Giờ (VN)",
    transaction_count: "Tổng giao dịch",
    success_count: "Thành công",
    failed_count: "Thất bại",
    amount_total: "Tổng amount (VND)",
  };
  const scope = `${snapshot.scope} · ${localTime(snapshot.window_start || null)} → ${localTime(snapshot.window_end || null)} · ${snapshot.status === "stale" ? "Dữ liệu đã cũ" : "Cùng phiên KPI CDC"}`;
  return (
    <div className="realtime-charts">
      <div className="realtime-chart">
        <h3>Giao dịch CDC theo phút</h3>
        <p>Mỗi điểm là một khoảng 60 giây trong cửa sổ CDC.</p>
        <Chart
          rows={rows}
          x="time_bucket"
          series={["transaction_count", "success_count", "failed_count"]}
          labelOverrides={labels}
          title="Giao dịch CDC theo phút"
          scope={scope}
        />
      </div>
      <div className="realtime-chart">
        <h3>Amount CDC theo phút</h3>
        <p>Tổng amount PAYMENT · VND · gồm thành công và thất bại.</p>
        <Chart
          rows={rows}
          x="time_bucket"
          series={["amount_total"]}
          labelOverrides={labels}
          title="Amount CDC theo phút"
          scope={scope}
        />
      </div>
    </div>
  );
}
