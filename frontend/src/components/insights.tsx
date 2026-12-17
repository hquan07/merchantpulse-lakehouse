"use client";
import Link from "next/link";
import {
  Activity,
  ArrowDownRight,
  ArrowUpRight,
  BellRing,
  Building2,
  ChevronDown,
  ChevronLeft,
  ChevronRight,
  ChevronUp,
  CircleHelp,
  Layers3,
  RefreshCw,
  SlidersHorizontal,
} from "lucide-react";
import { decimal } from "@/lib/format";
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
import { useEffect, useState } from "react";
import { Chart } from "./charts";
import type { Row } from "@/lib/types";

type Insight = {
  metric?: string;
  cluster_id?: number;
  merchant_id: string;
  data_date: string;
  reason?: string;
  severity?: string;
  actual?: string;
  baseline?: number;
  transaction_support?: number;
  label?: string;
  revenue_30d?: string;
  growth?: number;
  series?: Row[];
};
type Result = {
  status: string;
  run_id: string;
  model_version?: string;
  data_date?: string;
  rows?: Insight[];
  count?: number;
  counts?: { kind: string; n: number }[];
  merchants_to_review?: number;
  segmentation?: {
    groups: { cluster_id: number; label: string; size: number }[];
  };
};
export function Insights({ merchantId }: { merchantId?: string }) {
  const [collapsed, setCollapsed] = useState(false);
  const [draft, setDraft] = useState({
    start: "2026-11-01",
    end: "2026-11-30",
    mcc: "",
    severity: "",
  });
  const [refresh, setRefresh] = useState(0);
  const [kind, setKind] = useState("alerts");
  const [severity, setSeverity] = useState("");
  const [mcc, setMcc] = useState("");
  const [start, setStart] = useState("2026-11-01");
  const [end, setEnd] = useState("2026-11-30");
  const [page, setPage] = useState(1);
  const [metadata, setMetadata] = useState<Result>();
  const [data, setData] = useState<Result>();
  const [error, setError] = useState("");
  useEffect(() => {
    const controller = new AbortController();
    async function load() {
      setData(undefined);
      setError("");
      try {
        const read = async (url: string): Promise<Result> => {
          const response = await fetch(url, {
            signal: controller.signal,
            cache: "no-store",
          });
          const body = await response.json();
          if (!response.ok)
            throw new Error(body.error || "Không tải được insight");
          return body;
        };
        const meta = await read("/api/insights/metadata");
        if (controller.signal.aborted) return;
        setMetadata(meta);
        if (!meta.run_id) {
          setData(meta);
          return;
        }
        const params = new URLSearchParams({
          run_id: meta.run_id,
          page: String(page),
        });
        if (!merchantId) {
          params.set("start", start);
          params.set("end", end);
          if (severity && kind === "alerts") params.set("severity", severity);
          if (mcc) params.set("mcc_code", mcc);
        }
        const url = merchantId
          ? `/api/merchant/${encodeURIComponent(merchantId)}/insights`
          : `/api/insights/${kind}`;
        const result = await read(`${url}?${params}`);
        if (!controller.signal.aborted) setData(result);
      } catch (e) {
        if (!controller.signal.aborted)
          setError(e instanceof Error ? e.message : "Không tải được insight");
      }
    }
    void load();
    return () => controller.abort();
  }, [kind, severity, mcc, start, end, page, merchantId, refresh]);
  const available = data && data.status !== "unavailable";
  const loading = !data && !error;
  const counts = (type: string) =>
    metadata?.counts?.find((item) => item.kind === type)?.n;
  const total = data?.count || 0;
  const pages = Math.max(1, Math.ceil(total / 50));
  const displayDate = (value?: string) =>
    value ? value.split("-").reverse().join("/") : "—";
  const number = (value?: number) =>
    value === undefined ? "—" : decimal(String(value));
  const percent = (value?: number | null) =>
    value == null
      ? "—"
      : `${value > 0 ? "+" : ""}${new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 1 }).format(value * 100)}%`;
  const metricValue = (r: Insight, value?: string | number) => {
    if (value == null) return "—";
    if (
      r.metric?.endsWith("rate") ||
      r.reason?.includes("RATE") ||
      r.reason === "REFUND_SPIKE"
    )
      return `${new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 1 }).format(Number(value) * 100)}%`;
    return (
      decimal(String(value), 2) +
      (r.metric === "revenue" || r.reason?.startsWith("REVENUE") ? " ₫" : "")
    );
  };
  const reasons: Record<string, string> = {
    REVENUE_DROP: "Doanh thu giảm",
    REVENUE_SPIKE: "Doanh thu tăng",
    TRANSACTION_DROP: "Số giao dịch giảm",
    TRANSACTION_SPIKE: "Số giao dịch tăng",
    FAILED_RATE_SPIKE: "Tỷ lệ thất bại tăng",
    REFUND_SPIKE: "Hoàn tiền tăng",
    ACTIVITY_GAP: "Gián đoạn hoạt động",
  };
  const palette = ["#22d3ee", "#fbbf24", "#c4b5fd", "#34d399"];
  return (
    <section
      className="insights-workspace"
      aria-label="Merchant insights"
      aria-busy={loading}
    >
      <header className="page-heading insights-heading">
        <div>
          <p className="eyebrow">MERCHANT INTELLIGENCE</p>
          <h1>
            {merchantId ? "Insight merchant" : "Cảnh báo & phân nhóm merchant"}
          </h1>
          <p>Theo dõi tín hiệu bất thường và khám phá hành vi kinh doanh.</p>
        </div>
        <button onClick={() => setRefresh(refresh + 1)} disabled={loading}>
          <RefreshCw size={15} className={loading ? "insights-spin" : ""} /> Tải
          lại insight
        </button>
      </header>
      <div className="insights-context">
        <span className="insights-status">
          <i /> Dữ liệu mô phỏng
        </span>
        <span>Snapshot {displayDate(metadata?.data_date)}</span>
        <span>Phân tích theo ngày</span>
      </div>
      {(data?.status === "stale" || metadata?.status === "stale") && (
        <p className="feedback warning" role="status">
          Đầu vào đã thay đổi. Kết quả này cần được tính lại.
        </p>
      )}
      {!merchantId && (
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
            <strong>{number(counts("alerts"))}</strong>
            <p>Tổng tín hiệu theo ngày trong snapshot</p>
          </article>
          <article className="insights-stat">
            <div className="insights-stat-label">
              <span>Merchant đã phân nhóm</span>
              <Layers3 size={18} />
            </div>
            <strong>{number(counts("segments"))}</strong>
            <p>
              {metadata?.segmentation?.groups.length || "—"} nhóm hành vi kinh
              doanh
            </p>
          </article>
        </div>
      )}
      {!merchantId && (
        <form
          className="panel insights-filters"
          onSubmit={(e) => {
            e.preventDefault();
            setStart(draft.start);
            setEnd(draft.end);
            setMcc(draft.mcc.trim());
            setSeverity(draft.severity);
            setPage(1);
          }}
        >
          <div className="panel-heading filter-heading">
            <h2>
              <SlidersHorizontal size={16} /> Bộ lọc insight
            </h2>
            <button
              type="button"
              className="filter-toggle"
              aria-expanded={!collapsed}
              aria-controls="insights-filter-fields"
              onClick={() => setCollapsed(!collapsed)}
            >
              {collapsed ? <ChevronDown size={15} /> : <ChevronUp size={15} />}
              {collapsed ? "Hiện bộ lọc" : "Thu gọn"}
            </button>
          </div>
          <div
            className="filter-grid insights-filter-grid"
            id="insights-filter-fields"
            hidden={collapsed}
          >
            <label>
              Nội dung
              <select
                aria-label="Nội dung"
                value={kind}
                onChange={(e) => {
                  setKind(e.target.value);
                  setPage(1);
                }}
              >
                <option value="alerts">Cảnh báo</option>
                <option value="segments">Phân nhóm</option>
              </select>
            </label>
            <label>
              Từ ngày
              <input
                type="date"
                required
                value={draft.start}
                onChange={(e) => setDraft({ ...draft, start: e.target.value })}
              />
            </label>
            <label>
              Đến ngày
              <input
                type="date"
                required
                min={draft.start}
                value={draft.end}
                onChange={(e) => setDraft({ ...draft, end: e.target.value })}
              />
            </label>
            <label>
              Ngành MCC
              <input
                aria-label="Ngành MCC"
                placeholder="Tất cả ngành"
                maxLength={12}
                value={draft.mcc}
                onChange={(e) => setDraft({ ...draft, mcc: e.target.value })}
              />
            </label>
            {kind === "alerts" && (
              <label>
                Mức cảnh báo
                <select
                  aria-label="Mức cảnh báo"
                  value={draft.severity}
                  onChange={(e) =>
                    setDraft({ ...draft, severity: e.target.value })
                  }
                >
                  <option value="">Tất cả mức độ</option>
                  <option value="high">Cao</option>
                  <option value="medium">Trung bình</option>
                </select>
              </label>
            )}
            <button className="primary" type="submit">
              Áp dụng bộ lọc
            </button>
          </div>
        </form>
      )}
      <div className="insights-note">
        <CircleHelp size={16} />
        <p>
          Cảnh báo giúp xác định merchant cần xem xét thêm. Điểm bất thường thể
          hiện mức lệch so với tham chiếu, hiệu quả trên dữ liệu gốc chưa có
          nhãn xác nhận.
        </p>
      </div>
      {error && (
        <div className="feedback error" role="alert">
          {error}
        </div>
      )}
      {loading && (
        <div className="panel insights-state" role="status">
          <RefreshCw size={22} className="insights-spin" />
          <p>Đang tải insight…</p>
        </div>
      )}
      {data?.status === "unavailable" && (
        <div className="panel insights-state" role="status">
          <Activity size={24} />
          <h2>Insight chưa sẵn sàng</h2>
          <p>Thử tải lại để kiểm tra dữ liệu mới nhất.</p>
        </div>
      )}
      {available && !data.rows?.length && (
        <div className="panel insights-state">
          <SlidersHorizontal size={24} />
          <h2>Không có kết quả phù hợp</h2>
          <p>
            Thử điều chỉnh bộ lọc. Merchant có thể chưa đủ lịch sử hoặc số giao
            dịch để phân tích.
          </p>
        </div>
      )}
      {merchantId && data?.rows?.[0]?.series && (
        <Chart
          title="Doanh thu và tham chiếu"
          rows={data.rows[0].series}
          series={["revenue", "revenue_baseline"]}
          x="data_date"
        />
      )}
      {!merchantId && kind === "segments" && metadata?.segmentation && (
        <section className="panel">
          <div className="panel-heading">
            <h2>
              <Layers3 size={17} /> Quy mô nhóm tại snapshot
            </h2>
            <span className="insights-caption">
              Toàn bộ merchant đủ điều kiện
            </span>
          </div>
          <div className="insights-clusters">
            {metadata.segmentation.groups.map((group) => (
              <article
                key={group.cluster_id}
                style={{ borderTopColor: palette[group.cluster_id % 4] }}
              >
                <span className="insights-caption">
                  Nhóm {group.cluster_id + 1}
                </span>
                <h3>{group.label.replace(/ \(nhóm \d+\)$/, "")}</h3>
                <strong>
                  {number(group.size)} <small>merchant</small>
                </strong>
              </article>
            ))}
          </div>
        </section>
      )}
      {!merchantId && kind === "segments" && !!data?.rows?.length && (
        <section className="panel" aria-label="Doanh thu và tăng trưởng">
          <div className="panel-heading">
            <div>
              <h2>Doanh thu × tăng trưởng</h2>
              <p>Merchant trên trang hiện tại · màu theo nhóm</p>
            </div>
          </div>
          <div className="insights-scatter">
            <ResponsiveContainer width="100%" height="100%">
              <ScatterChart
                margin={{ top: 16, right: 20, left: 10, bottom: 16 }}
              >
                <CartesianGrid stroke="#243148" strokeDasharray="3 3" />
                <XAxis
                  type="number"
                  dataKey="revenue"
                  name="Doanh thu 30 ngày trước"
                  tick={{ fill: "#98a9c1", fontSize: 11 }}
                  tickFormatter={(v) =>
                    new Intl.NumberFormat("vi-VN", {
                      notation: "compact",
                    }).format(v)
                  }
                />
                <YAxis
                  type="number"
                  dataKey="growth"
                  name="Tăng trưởng"
                  tick={{ fill: "#98a9c1", fontSize: 11 }}
                  tickFormatter={(v) => percent(v)}
                />
                <Tooltip
                  cursor={{ strokeDasharray: "3 3" }}
                  contentStyle={{
                    background: "#101a2b",
                    border: "1px solid #243148",
                    borderRadius: 10,
                  }}
                  formatter={(value, name) =>
                    name === "Tăng trưởng"
                      ? percent(Number(value))
                      : `${decimal(String(value), 2)} ₫`
                  }
                />
                <Scatter
                  data={data.rows
                    .filter((r) => r.growth != null)
                    .map((r) => ({ ...r, revenue: Number(r.revenue_30d) }))}
                >
                  {data.rows
                    .filter((r) => r.growth != null)
                    .map((r, i) => (
                      <Cell key={i} fill={palette[(r.cluster_id || 0) % 4]} />
                    ))}
                </Scatter>
              </ScatterChart>
            </ResponsiveContainer>
          </div>
        </section>
      )}
      {!merchantId && !!data?.rows?.length && (
        <section className="panel insights-results">
          <div className="panel-heading">
            <div>
              <h2>
                {kind === "alerts" ? (
                  <BellRing size={17} />
                ) : (
                  <Layers3 size={17} />
                )}{" "}
                {kind === "alerts"
                  ? "Danh sách cảnh báo"
                  : "Danh sách merchant"}
                <span className="insights-count">{number(total)}</span>
              </h2>
              <p>
                {displayDate(start)} – {displayDate(end)}
                {mcc ? ` · MCC ${mcc}` : " · Tất cả ngành MCC"}
              </p>
            </div>
            <span className="insights-caption">50 kết quả / trang</span>
          </div>
          <p className="insights-scroll-hint">
            Vuốt ngang để xem đầy đủ các cột.
          </p>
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
                      <th className="insights-numeric">
                        Doanh thu 30 ngày trước
                      </th>
                      <th className="insights-numeric">Tăng trưởng</th>
                    </>
                  )}
                </tr>
              </thead>
              <tbody>
                {data.rows.map((r, i) => (
                  <tr key={`${r.merchant_id}-${r.data_date}-${i}`}>
                    <td>
                      <Link
                        className="insights-merchant"
                        href={`/merchants/${encodeURIComponent(r.merchant_id)}`}
                      >
                        <Building2 size={14} />
                        {r.merchant_id}
                        <ChevronRight size={13} />
                      </Link>
                    </td>
                    <td className="insights-date">
                      {displayDate(r.data_date)}
                    </td>
                    <td>
                      {kind === "alerts" ? (
                        <span className="insights-signal">
                          {r.reason?.endsWith("DROP") ||
                          r.reason === "ACTIVITY_GAP" ? (
                            <ArrowDownRight size={16} />
                          ) : (
                            <ArrowUpRight size={16} />
                          )}{" "}
                          {reasons[r.reason || ""] || r.reason}
                        </span>
                      ) : (
                        <span
                          className="insights-cluster-label"
                          style={{
                            borderLeftColor: palette[(r.cluster_id || 0) % 4],
                          }}
                        >
                          {r.label}
                        </span>
                      )}
                    </td>
                    {kind === "alerts" ? (
                      <>
                        <td>
                          <span
                            className={`insights-severity insights-severity-${r.severity}`}
                          >
                            <i />
                            {r.severity === "high"
                              ? "Cao"
                              : r.severity === "medium"
                                ? "Trung bình"
                                : "Thấp"}
                          </span>
                        </td>
                        <td className="insights-numeric insights-actual">
                          {metricValue(r, r.actual)}
                        </td>
                        <td className="insights-numeric insights-reference">
                          {metricValue(r, r.baseline)}
                        </td>
                        <td className="insights-numeric">
                          {number(r.transaction_support)}
                        </td>
                      </>
                    ) : (
                      <>
                        <td className="insights-numeric insights-actual">
                          {r.revenue_30d == null
                            ? "—"
                            : `${decimal(r.revenue_30d)} ₫`}
                        </td>
                        <td
                          className={`insights-numeric ${(r.growth || 0) > 0 ? "positive" : (r.growth || 0) < 0 ? "negative" : ""}`}
                        >
                          {percent(r.growth)}
                        </td>
                      </>
                    )}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <footer className="pagination insights-pagination">
            <span>
              Hiển thị {number((page - 1) * 50 + 1)}–
              {number(Math.min(page * 50, total))} / {number(total)} kết quả
            </span>
            <div>
              <button
                aria-label="Trang trước"
                disabled={page <= 1 || loading}
                onClick={() => setPage(page - 1)}
              >
                <ChevronLeft size={15} />
              </button>
              <span>
                Trang <strong>{page}</strong> / {pages}
              </span>
              <button
                aria-label="Trang sau"
                disabled={page >= pages || loading}
                onClick={() => setPage(page + 1)}
              >
                <ChevronRight size={15} />
              </button>
            </div>
          </footer>
        </section>
      )}
      <details className="insights-provenance">
        <summary>Thông tin dữ liệu và phương pháp</summary>
        <p>
          Snapshot {displayDate(metadata?.data_date)} ·{" "}
          {metadata?.model_version || "Chưa có model"}. Các số tổng quan áp dụng
          cho toàn bộ snapshot, bảng dữ liệu áp dụng bộ lọc đang chọn.
        </p>
      </details>
    </section>
  );
}

export function InsightsSummary() {
  const [data, setData] = useState<Result>();
  useEffect(() => {
    const controller = new AbortController();
    fetch("/api/insights/metadata", { signal: controller.signal })
      .then((r) => r.json())
      .then(setData)
      .catch(() => {});
    return () => controller.abort();
  }, []);
  return (
    <p className="panel">
      <Link href="/insights">
        {data?.merchants_to_review === undefined
          ? "Xem Alert Center"
          : `${data.merchants_to_review} merchant cần kiểm tra · dữ liệu ${data.data_date}`}
      </Link>
    </p>
  );
}
