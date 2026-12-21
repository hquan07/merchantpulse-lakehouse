"use client";
import { useRouter } from "next/navigation";
import { useEffect, useRef, useState } from "react";
import Link from "next/link";
import {
  ResponsiveContainer,
  ScatterChart,
  Scatter,
  XAxis,
  YAxis,
  Tooltip,
  CartesianGrid,
  Cell,
} from "recharts";
import { Chart } from "./charts";
import { csv, decimal } from "@/lib/format";
import { chartSvg, pngFromSvg, saveBlob } from "@/lib/chart-export";
import type { Row } from "@/lib/types";
export type Profile = Record<
  string,
  {
    median: number | null;
    q1: number | null;
    q3: number | null;
    support?: number;
  }
>;
export type Segment = {
  label: string;
  peer_count: number;
  peer_profile: Profile;
  feature_values: Record<string, number | string | null>;
  peer_revenue_percentile: number;
};
export type Forecast = {
  series_id: string;
  metric: string;
  forecast_origin: string;
  model_version: string;
  chart: Row[];
  evaluation: {
    selected: string;
    holdout: Record<
      string,
      { mae: number; wape: number | null; absolute_error_by_horizon: number[] }
    >;
  };
};
const palette = ["#22d3ee", "#fbbf24", "#c4b5fd", "#34d399"];
const labels: Record<string, string> = {
  revenue_30d_prior: "Doanh thu 30 ngày trước snapshot",
  active_days_30d_prior: "Ngày hoạt động",
  growth_7d_prior: "Tăng trưởng 7 ngày",
  volatility_prior: "Độ biến động",
  pos_share_30d_prior: "Tỷ trọng POS",
};
function value(key: string, n: unknown) {
  if (n == null) return "—";
  const v = Number(n);
  return key.includes("share") || key.includes("growth")
    ? `${decimal(String(v * 100), 1)}%`
    : decimal(String(n), 2) + (key.includes("revenue") ? " ₫" : "");
}
export function PeerPanel({
  snapshot,
  segment,
  status,
}: {
  snapshot?: string;
  segment?: Segment | null;
  status?: string;
}) {
  if (!segment)
    return (
      <p className="feedback">
        Chưa đủ điều kiện phân nhóm và so sánh peer ·{" "}
        {status || "insufficient_history"}
      </p>
    );
  return (
    <section className="panel">
      <div className="panel-heading">
        <div>
          <h2>Nhóm hành vi & so sánh peer</h2>
          <p>
            Cửa sổ peer dùng 30 ngày trước snapshot, không bao gồm ngày
            snapshot. Chỉ số hồ sơ 360 bao gồm ngày snapshot.
          </p>
          {snapshot && (
            <p>
              Cửa sổ 30 ngày trước snapshot:{" "}
              {new Date(Date.parse(snapshot) - 30 * 86400000)
                .toISOString()
                .slice(0, 10)}{" "}
              →{" "}
              {new Date(Date.parse(snapshot) - 86400000)
                .toISOString()
                .slice(0, 10)}
            </p>
          )}
          <p>
            {segment.label} · {segment.peer_count} merchant cùng nhóm ·
            percentile doanh thu{" "}
            {decimal(String(segment.peer_revenue_percentile * 100), 1)}%
          </p>
        </div>
      </div>
      <div className="table-scroll">
        <table className="numeric-table">
          <thead>
            <tr>
              <th>Chỉ số</th>
              <th>Merchant</th>
              <th>Median nhóm</th>
              <th>IQR nhóm (Q1–Q3)</th>
            </tr>
          </thead>
          <tbody>
            {Object.entries(segment.peer_profile).map(([key, p]) => (
              <tr key={key}>
                <td>{labels[key] || key}</td>
                <td>{value(key, segment.feature_values[key])}</td>
                <td>{value(key, p.median)}</td>
                <td>
                  {value(key, p.q1)} – {value(key, p.q3)}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </section>
  );
}
export function ClusterProfiles({
  groups,
}: {
  groups: {
    cluster_id: number;
    label: string;
    size: number;
    profile?: Profile;
  }[];
}) {
  return (
    <details className="panel insights-profile-details">
      <summary>Median và IQR theo nhóm</summary>
      <div className="table-scroll">
        <table className="cluster-table">
          <thead>
            <tr>
              <th>Nhóm</th>
              <th>Chỉ số</th>
              <th>Median</th>
              <th>Q1</th>
              <th>Q3</th>
            </tr>
          </thead>
          <tbody>
            {groups.flatMap((group) =>
              Object.entries(group.profile || {}).map(([key, p]) => (
                <tr key={`${group.cluster_id}-${key}`}>
                  <td>Nhóm {group.cluster_id + 1}</td>
                  <td>{labels[key] || key}</td>
                  <td>{value(key, p.median)}</td>
                  <td>{value(key, p.q1)}</td>
                  <td>{value(key, p.q3)}</td>
                </tr>
              )),
            )}
          </tbody>
        </table>
      </div>
    </details>
  );
}
export function ForecastPanel({ rows }: { rows: Forecast[] }) {
  const [choice, setChoice] = useState("");
  const selected =
    rows.find((r) => `${r.series_id}/${r.metric}` === choice) ||
    rows.find((r) => r.series_id === "SYSTEM" && r.metric === "revenue") ||
    rows[0];
  if (!selected)
    return <p className="feedback">Chưa có chuỗi đủ điều kiện dự báo.</p>;
  const revenue = selected.metric === "revenue";
  const actual = revenue ? "revenue_actual" : "transactions_actual",
    forecast = revenue ? "revenue_forecast" : "transactions_forecast";
  const chart = selected.chart.map((r) => ({
    data_date: r.data_date,
    [actual]: r.actual,
    [forecast]: r.forecast,
  }));
  return (
    <section aria-label="Dự báo 7 ngày">
      <div className="panel-heading insights-forecast-heading">
        <div>
          <h2>Dự báo 7 ngày từ snapshot {selected.forecast_origin}</h2>
          <p>
            {selected.model_version} · actual nét liền, forecast nét đứt · lịch
            sử mô phỏng đã hoàn thiện
          </p>
        </div>
        <label>
          Chuỗi dự báo
          <select
            aria-label="Chuỗi dự báo"
            value={`${selected.series_id}/${selected.metric}`}
            onChange={(e) => setChoice(e.target.value)}
          >
            {rows.map((r) => (
              <option
                key={`${r.series_id}/${r.metric}`}
                value={`${r.series_id}/${r.metric}`}
              >
                {r.series_id === "SYSTEM"
                  ? "Toàn hệ thống"
                  : r.series_id.replace("MCC_", "MCC ")}{" "}
                ·{" "}
                {r.metric === "revenue" ? "Doanh thu" : "Giao dịch thành công"}
              </option>
            ))}
          </select>
        </label>
      </div>
      <Chart
        showTitle
        key={`${selected.series_id}/${selected.metric}`}
        title={
          revenue ? "Dự báo doanh thu (VND)" : "Dự báo giao dịch thành công"
        }
        forecastOrigin={selected.forecast_origin}
        rows={chart}
        x="data_date"
        series={[actual, forecast]}
        labelOverrides={{ [actual]: "Thực tế", [forecast]: "Dự báo" }}
        scope={`Origin ${selected.forecast_origin} · ${selected.model_version}`}
      />
      <section className="panel">
        <div className="panel-heading">
          <h2>Đối chiếu trên holdout 7 ngày</h2>
        </div>
        <div className="table-scroll">
          <table className="numeric-table">
            <thead>
              <tr>
                <th>Phương pháp</th>
                <th>MAE</th>
                <th>WAPE</th>
                <th>Sai số tuyệt đối theo horizon H1 → H7</th>
              </tr>
            </thead>
            <tbody>
              {Object.entries(selected.evaluation.holdout).map(
                ([name, result]) => (
                  <tr key={name}>
                    <td>
                      {name === "ets" ? "ETS" : "Seasonal naïve (7 ngày)"}
                      {name === selected.evaluation.selected
                        ? " · được chọn"
                        : ""}
                    </td>
                    <td>{decimal(String(result.mae), 2)}</td>
                    <td>
                      {result.wape == null
                        ? "Không xác định (mẫu số 0)"
                        : `${decimal(String(result.wape * 100), 2)}%`}
                    </td>
                    <td>
                      {result.absolute_error_by_horizon
                        .map((v) => decimal(String(v), 1))
                        .join(" · ")}
                    </td>
                  </tr>
                ),
              )}
            </tbody>
          </table>
        </div>
      </section>
    </section>
  );
}
export function Heatmap({
  runId,
  mcc,
  merchant,
}: {
  runId: string;
  mcc: string;
  merchant?: string;
}) {
  const [data, setData] = useState<{ merchant_id: string; series: Row[] }[]>();
  const [error, setError] = useState(false);
  const [open, setOpen] = useState(false);
  useEffect(() => {
    if (!open) return;
    const c = new AbortController();
    const params = new URLSearchParams({ run_id: runId });
    if (mcc) params.set("mcc_code", mcc);
    if (merchant) params.set("merchant_id", merchant);
    fetch(`/api/insights/heatmap?${params}`, { signal: c.signal })
      .then((r) => r.json())
      .then((body) => {
        if (
          body.status === "unavailable" ||
          !Array.isArray(body.rows) ||
          body.rows.some(
            (row: { series?: unknown }) => !Array.isArray(row.series),
          )
        )
          setError(true);
        else setData(body.rows);
      })
      .catch(() => {
        if (!c.signal.aborted) setError(true);
      });
    return () => c.abort();
  }, [runId, mcc, merchant, open]);
  return (
    <details
      className="panel insights-profile-details"
      open={open}
      onToggle={(event) => setOpen(event.currentTarget.open)}
    >
      <summary>
        Heatmap merchant × ngày · 12 merchant ưu tiên theo số ngày có tín hiệu,
        14 ngày cuối snapshot
      </summary>
      {error ? (
        <p className="feedback">Heatmap chưa sẵn sàng.</p>
      ) : !data ? (
        <p className="feedback">Đang tải heatmap…</p>
      ) : (
        <>
          <ul
            className="insights-heatmap-legend"
            aria-label="Chú thích heatmap"
          >
            <li>
              <span
                className="heat-legend-swatch heat-alert"
                aria-hidden="true"
              />
              Có tín hiệu
            </li>
            <li>
              <span
                className="heat-legend-swatch heat-clear"
                aria-hidden="true"
              />
              Không có tín hiệu
            </li>
            <li>
              <span
                className="heat-legend-swatch heat-unscored"
                aria-hidden="true"
              />
              Không đủ điều kiện chấm điểm
            </li>
          </ul>
          <div className="table-scroll">
            <table className="insights-heatmap">
              <thead>
                <tr>
                  <th>Merchant</th>
                  {data[0]?.series.map((r) => (
                    <th key={String(r.data_date)}>
                      {String(r.data_date).slice(5)}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {data.map((row) => (
                  <tr key={row.merchant_id}>
                    <td>
                      <Link href={`/merchants/${row.merchant_id}`}>
                        {row.merchant_id}
                      </Link>
                    </td>
                    {row.series.map((point) => (
                      <td key={String(point.data_date)}>
                        <span
                          className={`heat-cell ${point.eligibility !== "eligible" ? "heat-unscored" : point.signal_reasons ? "heat-alert" : "heat-clear"}`}
                          role="img"
                          aria-label={`${row.merchant_id}, ${point.data_date}, ${point.eligibility}, ${point.signal_reasons || "không có tín hiệu"}`}
                          title={`${point.data_date} · ${point.eligibility} · ${point.signal_reasons || "không có tín hiệu"}`}
                        />
                      </td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </>
      )}
    </details>
  );
}
export function ClusterScatter({
  rows,
}: {
  rows: {
    merchant_id: string;
    revenue_30d?: string;
    growth?: number;
    cluster_id?: number;
  }[];
}) {
  const router = useRouter();
  const [zoom, setZoom] = useState(1),
    [saving, setSaving] = useState(false),
    [error, setError] = useState("");
  const root = useRef<HTMLDivElement>(null);
  const points = rows
    .filter((r) => r.growth != null)
    .map((r) => ({ ...r, revenue: Number(r.revenue_30d) }));
  const max = Math.max(1, ...points.map((r) => r.revenue)) / zoom;
  const save = async (kind: "csv" | "svg" | "png") => {
    setSaving(true);
    setError("");
    try {
      if (kind === "csv") {
        saveBlob(
          new Blob(
            [
              csv(
                points.map((r) => ({
                  merchant_id: r.merchant_id,
                  revenue: r.revenue_30d || null,
                  growth: r.growth ?? null,
                  cluster_id: r.cluster_id ?? null,
                })),
              ),
            ],
            { type: "text/csv;charset=utf-8" },
          ),
          "merchant-segments-cohort.csv",
        );
      } else {
        const svg = root.current?.querySelector<SVGSVGElement>(
          "svg.recharts-surface",
        );
        if (!svg) throw Error();
        const source = chartSvg(
          svg,
          "Doanh thu × tăng trưởng",
          "Toàn bộ merchant trong phạm vi lọc",
          palette.map((color, i) => ({
            label: `Nhóm ${i + 1}`,
            color,
            dashed: false,
          })),
        );
        saveBlob(
          kind === "svg"
            ? new Blob([source], { type: "image/svg+xml" })
            : await pngFromSvg(source),
          `merchant-segments-cohort.${kind}`,
        );
      }
    } catch {
      setError("Không thể xuất biểu đồ. Vui lòng thử lại.");
    } finally {
      setSaving(false);
    }
  };
  return (
    <section className="panel" aria-label="Doanh thu và tăng trưởng">
      <div className="panel-heading">
        <div>
          <h2>Doanh thu × tăng trưởng</h2>
          <p>Toàn bộ merchant trong phạm vi lọc · màu theo nhóm</p>
        </div>
        <div className="insights-chart-controls">
          <button
            onClick={() => setZoom(Math.min(zoom * 2, 16))}
            disabled={zoom >= 16}
          >
            Phóng to
          </button>
          <button onClick={() => setZoom(1)} disabled={zoom === 1}>
            Đặt lại
          </button>
          {(["csv", "svg", "png"] as const).map((kind) => (
            <button
              disabled={saving}
              key={kind}
              onClick={() => void save(kind)}
            >
              {kind.toUpperCase()}
            </button>
          ))}
        </div>
      </div>
      {error && <p role="alert">{error}</p>}
      <div className="insights-scatter" ref={root}>
        <ResponsiveContainer width="100%" height="100%">
          <ScatterChart margin={{ top: 16, right: 20, left: 10, bottom: 16 }}>
            <CartesianGrid stroke="#243148" strokeDasharray="3 3" />
            <XAxis
              type="number"
              dataKey="revenue"
              name="Doanh thu 30 ngày trước"
              domain={[0, max]}
              allowDataOverflow
              tick={{ fill: "#98a9c1", fontSize: 11 }}
              tickFormatter={(v) =>
                new Intl.NumberFormat("vi-VN", { notation: "compact" }).format(
                  v,
                )
              }
            />
            <YAxis
              type="number"
              dataKey="growth"
              name="Tăng trưởng"
              tick={{ fill: "#98a9c1", fontSize: 11 }}
              tickFormatter={(v) => `${Math.round(v * 100)}%`}
            />
            <Tooltip
              contentStyle={{
                background: "#101a2b",
                border: "1px solid #243148",
              }}
              formatter={(v, name) =>
                name === "Tăng trưởng"
                  ? `${decimal(String(Number(v) * 100), 1)}%`
                  : `${decimal(String(v), 2)} ₫`
              }
            />
            <Scatter data={points} isAnimationActive={false}>
              {points.map((r, i) => (
                <Cell
                  key={i}
                  cursor="pointer"
                  onClick={() =>
                    router.push(
                      `/merchants/${encodeURIComponent(r.merchant_id)}`,
                    )
                  }
                  fill={palette[(r.cluster_id || 0) % 4]}
                />
              ))}
            </Scatter>
          </ScatterChart>
        </ResponsiveContainer>
      </div>
    </section>
  );
}
