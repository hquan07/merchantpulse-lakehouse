"use client";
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
import { useEffect, useState } from "react";
import { Chart } from "./charts";
import type { Row } from "@/lib/types";

type Insight = {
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
  merchants_to_review?: number;
  segmentation?: {
    groups: { cluster_id: number; label: string; size: number }[];
  };
};
export function Insights({ merchantId }: { merchantId?: string }) {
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
  const change = (setter: (value: string) => void, value: string) => {
    setter(value);
    setPage(1);
  };
  return (
    <section
      style={{ minWidth: 0, overflowWrap: "anywhere" }}
      className="panel"
      aria-label="Merchant insights"
    >
      <h1>
        {merchantId ? "Insight merchant" : "Alert Center và phân nhóm merchant"}
      </h1>
      <button onClick={() => setRefresh(refresh + 1)}>Tải lại insight</button>
      <p>
        Dữ liệu synthetic theo ngày ·{" "}
        {metadata?.data_date || "Chưa có snapshot"} · {metadata?.model_version}
      </p>
      {metadata?.status === "stale" && (
        <p role="status">Đầu vào đã thay đổi. Kết quả này cần được tính lại.</p>
      )}
      {metadata?.merchants_to_review !== undefined && !merchantId && (
        <p>
          <strong>{metadata.merchants_to_review}</strong> merchant có tín hiệu
          cần kiểm tra trong snapshot đã publish.
        </p>
      )}
      <p>
        Điểm bất thường thể hiện mức lệch so với tham chiếu. Hiệu quả trên dữ
        liệu gốc chưa có nhãn xác nhận.
      </p>
      {!merchantId && (
        <fieldset>
          <legend>Bộ lọc insight</legend>
          <label>
            Nội dung{" "}
            <select
              value={kind}
              onChange={(e) => change(setKind, e.target.value)}
            >
              <option value="alerts">Cảnh báo</option>
              <option value="segments">Phân nhóm</option>
            </select>
          </label>{" "}
          <label>
            Từ ngày{" "}
            <input
              type="date"
              value={start}
              onChange={(e) => change(setStart, e.target.value)}
            />
          </label>{" "}
          <label>
            Đến ngày{" "}
            <input
              type="date"
              value={end}
              onChange={(e) => change(setEnd, e.target.value)}
            />
          </label>{" "}
          <label>
            MCC{" "}
            <input
              value={mcc}
              maxLength={12}
              onChange={(e) => change(setMcc, e.target.value)}
            />
          </label>{" "}
          {kind === "alerts" && (
            <label>
              Mức cảnh báo{" "}
              <select
                value={severity}
                onChange={(e) => change(setSeverity, e.target.value)}
              >
                <option value="">Tất cả</option>
                <option value="high">Cao</option>
                <option value="medium">Trung bình</option>
              </select>
            </label>
          )}
        </fieldset>
      )}
      {error && <p role="alert">{error}</p>}
      {!data && !error && <p role="status">Đang tải insight…</p>}
      {data?.status === "unavailable" && (
        <p role="status">Insight chưa sẵn sàng.</p>
      )}
      {data && data.status !== "unavailable" && data.rows?.length === 0 && (
        <p>
          Không có kết quả phù hợp. Merchant có thể chưa đủ lịch sử hoặc volume.
        </p>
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
        <div>
          <h2>Quy mô nhóm tại snapshot</h2>
          {metadata.segmentation.groups.map((group) => (
            <p key={group.cluster_id}>
              {group.label} · {group.size} merchant
            </p>
          ))}
        </div>
      )}
      {!merchantId && kind === "segments" && !!data?.rows?.length && (
        <section aria-label="Doanh thu và tăng trưởng">
          <h2>Doanh thu × tăng trưởng · merchant trên trang này</h2>
          <div style={{ height: 320, minWidth: 0 }}>
            <ResponsiveContainer width="100%" height="100%">
              <ScatterChart>
                <CartesianGrid />
                <XAxis
                  type="number"
                  dataKey="revenue"
                  name="Doanh thu 30 ngày trước"
                />
                <YAxis type="number" dataKey="growth" name="Tăng trưởng" />
                <Tooltip cursor={{ strokeDasharray: "3 3" }} />
                <Scatter
                  data={data.rows
                    .filter((r) => r.growth != null)
                    .map((r) => ({ ...r, revenue: Number(r.revenue_30d) }))}
                >
                  {data.rows
                    .filter((r) => r.growth != null)
                    .map((r, i) => (
                      <Cell
                        key={i}
                        fill={
                          ["#22d3ee", "#fbbf24", "#c4b5fd", "#34d399"][
                            Number(
                              (r as Insight & { cluster_id: number })
                                .cluster_id,
                            ) % 4
                          ]
                        }
                      />
                    ))}
                </Scatter>
              </ScatterChart>
            </ResponsiveContainer>
          </div>
        </section>
      )}
      {!merchantId && !!data?.rows?.length && (
        <div style={{ overflowX: "auto" }}>
          <table>
            <thead>
              <tr>
                <th>Merchant</th>
                <th>Ngày</th>
                <th>{kind === "alerts" ? "Tín hiệu" : "Nhóm"}</th>
                <th>
                  {kind === "alerts"
                    ? "Thực tế / tham chiếu"
                    : "Doanh thu 30 ngày trước"}
                </th>
                <th>
                  {kind === "alerts" ? "Mức / số giao dịch" : "Tăng trưởng"}
                </th>
              </tr>
            </thead>
            <tbody>
              {data.rows.map((r, i) => (
                <tr key={`${r.merchant_id}-${r.data_date}-${i}`}>
                  <td>
                    <Link
                      href={`/merchants/${encodeURIComponent(r.merchant_id)}`}
                    >
                      {r.merchant_id}
                    </Link>
                  </td>
                  <td>{r.data_date}</td>
                  <td>{r.reason || r.label}</td>
                  <td>
                    {kind === "alerts"
                      ? `${r.actual} / ${r.baseline}`
                      : r.revenue_30d}
                  </td>
                  <td>
                    {kind === "alerts"
                      ? `${r.severity} · ${r.transaction_support}`
                      : r.growth === null
                        ? "Chưa đủ dữ liệu"
                        : r.growth?.toFixed(3)}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      {!merchantId && data && data.status !== "unavailable" && (
        <p>
          <button disabled={page <= 1} onClick={() => setPage(page - 1)}>
            Trang trước
          </button>{" "}
          Trang {page} · {data.count} kết quả{" "}
          <button
            disabled={page * 50 >= (data.count || 0)}
            onClick={() => setPage(page + 1)}
          >
            Trang sau
          </button>
        </p>
      )}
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
