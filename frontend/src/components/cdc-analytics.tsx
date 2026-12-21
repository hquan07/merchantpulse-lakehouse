"use client";
import { usePanelState } from "@/lib/panel-state";
import { ReportInfo } from "./report-info";
import { useEffect, useState } from "react";
import Link from "next/link";
import { useRouter, useSearchParams } from "next/navigation";
import { useQuery } from "@/lib/api";
import { csv, format, localTimestamp as local } from "@/lib/format";
import { labels, metricKeys, routes, screens } from "@/lib/screens";
import { compareNumeric } from "@/lib/sorting";
import type { CdcAnalyticsResponse, Tab } from "@/lib/types";
import { Chart } from "./charts";
import { MetricCard } from "./metric-dialog";
import { CdcProducer } from "./cdc-producer";
import { SavedFilters } from "./saved-filters";

export function CdcAnalytics({ tab }: { tab: Tab }) {
  const [collapsed, toggleCollapsed] = usePanelState(`mp-filters-cdc-${tab}`);
  const router = useRouter(),
    search = useSearchParams();
  const windowMinutes = ["5", "15", "60"].includes(
    search.get("window_minutes") || "",
  )
    ? search.get("window_minutes")!
    : "15";
  const merchant = search.get("merchant_id") || "",
    store = tab === "merchant" ? "" : search.get("store_id") || "";
  const live = search.get("live_refresh") === "1";
  const [refresh, setRefresh] = useState(0),
    [metric, setMetric] = useState("");
  const rawPage = Number(search.get("cdc_page"));
  const page = Number.isInteger(rawPage) && rawPage > 0 ? rawPage : 1;
  const sortOptions = [
    "revenue",
    "net_revenue",
    "txn_count",
    "failed_txn_count",
  ];
  const sort =
    sortOptions.find((key) => key === search.get("cdc_sort")) || "revenue";
  const params = new URLSearchParams({ window_minutes: windowMinutes });
  if (merchant) params.set("merchant_id", merchant);
  if (store) params.set("store_id", store);
  const request = useQuery<CdcAnalyticsResponse>(
    `/api/dashboard/realtime/analytics?${params}`,
    refresh,
  );
  const data = request.data;
  const merchantNames = Object.fromEntries(
    (data?.metadata || [])
      .filter((row) => row.merchant_name)
      .map((row) => [row.merchant_id, row.merchant_name!]),
  );
  const storeNames = Object.fromEntries(
    (data?.metadata || [])
      .filter((row) => row.store_name)
      .map((row) => [row.store_id, row.store_name!]),
  );
  const identityLabel = (id: string, names: Record<string, string>) =>
    names[id] ? `${names[id]} · ${id}` : id;
  const apply = (values: Record<string, string>) => {
    const next = new URLSearchParams(search.toString());
    next.set("source", "cdc");
    for (const [key, value] of Object.entries(values)) {
      if (value) next.set(key, value);
      else next.delete(key);
    }
    if (tab === "merchant") next.delete("store_id");
    if (
      ["window_minutes", "merchant_id", "store_id", "cdc_sort"].some(
        (key) => key in values,
      )
    )
      next.delete("cdc_page");
    router.push(`${routes[tab]}?${next}`, { scroll: false });
  };
  useEffect(() => {
    if (!live) return;
    const timer = setInterval(() => setRefresh((v) => v + 1), 15000);
    return () => clearInterval(timer);
  }, [live]);
  const rows = tab === "sales" ? data?.stores || [] : data?.merchants || [];
  const sorted = [...rows].sort((a, b) =>
    compareNumeric(a[sort], b[sort], "desc"),
  );
  const current = Math.min(page, Math.max(1, Math.ceil(sorted.length / 25)));
  const shown = sorted.slice((current - 1) * 25, current * 25);
  const topMerchants = [...(data?.merchants || [])]
    .sort((a, b) =>
      compareNumeric(a[metric || "revenue"], b[metric || "revenue"], "desc"),
    )
    .slice(0, 10);
  const merchants = [
    ...new Set([
      ...(data?.metadata.map((row) => row.merchant_id) || []),
      ...(merchant ? [merchant] : []),
    ]),
  ];
  const stores = [
    ...new Set([
      ...(data?.metadata
        .filter((row) => !merchant || row.merchant_id === merchant)
        .map((row) => row.store_id) || []),
      ...(store ? [store] : []),
    ]),
  ];
  const scope = `CDC ${windowMinutes} phút · ${local(data?.window_start || null)} → ${local(data?.window_end || null)}`;
  const trend =
    data?.chart.map((row) => ({
      ...row,
      time_bucket: new Intl.DateTimeFormat("vi-VN", {
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
        timeZone: "Asia/Ho_Chi_Minh",
      }).format(new Date(String(row.bucket_start))),
    })) || [];
  const metricSeries =
    metric && Object.hasOwn(trend[0] || {}, metric)
      ? [metric]
      : ["revenue", "net_revenue"];
  const keys =
    tab === "sales"
      ? [
          "merchant_id",
          "merchant_name",
          "store_id",
          "store_name",
          "revenue",
          "net_revenue",
          "txn_count",
          "failed_txn_count",
          "avg_ticket",
          "success_rate",
          "refund_amount",
        ]
      : [
          "merchant_id",
          "merchant_name",
          "revenue",
          "net_revenue",
          "txn_count",
          "failed_txn_count",
          "refund_amount",
        ];
  const download = () => {
    const selected = shown.map((row) =>
      Object.fromEntries(keys.map((key) => [key, row[key] ?? null])),
    );
    const url = URL.createObjectURL(
      new Blob([csv(selected)], { type: "text/csv;charset=utf-8" }),
    );
    const a = document.createElement("a");
    a.href = url;
    a.download = `merchantpulse-cdc-${tab}.csv`;
    a.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  };
  return (
    <>
      <div className="page-heading">
        <div>
          <p className="eyebrow">PHÂN TÍCH / CDC GẦN REALTIME</p>
          <h1>{screens[tab].title}</h1>
          <p>
            {data?.scope || "Chỉ giao dịch sau CDC cutover"} · {windowMinutes}{" "}
            phút gần nhất
          </p>
        </div>
        <div className="actions">
          <ReportInfo>
            <section>
              <h2>Phạm vi CDC</h2>
              <p>
                Các chỉ số lấy từ cùng snapshot CDC sau cutover, trong cửa sổ{" "}
                {windowMinutes} phút. Thời gian hiển thị theo Asia/Ho_Chi_Minh.
              </p>
              <p>
                Tăng trưởng kỳ trước và hạng MCC thuộc báo cáo batch. Hồ sơ
                batch mở dữ liệu Gold riêng và không cộng vào KPI CDC.
              </p>
              <p>
                Dữ liệu giao dịch CDC trong phiên này là dữ liệu tổng hợp. Tự
                làm mới chỉ đọc lại dữ liệu, không khởi động nguồn phát.
              </p>
            </section>
            {data?.catalog && (
              <section>
                <h2>Danh mục merchant và cửa hàng</h2>
                <p>
                  Tên và mã được đối chiếu theo danh mục batch chụp lúc{" "}
                  {local(data.catalog.captured_at)}. Giao dịch cũ tự rời cửa sổ
                  thời gian.
                </p>
              </section>
            )}
          </ReportInfo>
          <button onClick={() => setRefresh((v) => v + 1)}>
            Tải lại phân tích CDC
          </button>
          <button
            aria-pressed={live}
            onClick={() => apply({ live_refresh: live ? "" : "1" })}
          >
            {live ? "Tạm dừng làm mới CDC" : "Tự làm mới CDC · 15 giây"}
          </button>
        </div>
      </div>
      <section
        className="panel cdc-analytics-filters"
        aria-label="Phạm vi phân tích CDC"
      >
        <div className="panel-heading">
          <h2>Phạm vi CDC</h2>
          <div className="filter-heading-actions">
            <SavedFilters
              scope={`cdc:${tab}`}
              current={{
                window_minutes: windowMinutes,
                merchant_id: merchant,
                store_id: store,
              }}
              onApply={apply}
              onReset={() =>
                apply({ window_minutes: "15", merchant_id: "", store_id: "" })
              }
            />
            <button
              aria-expanded={!collapsed}
              aria-controls="cdc-filter-fields"
              onClick={toggleCollapsed}
            >
              {collapsed ? "Hiện bộ lọc CDC" : "Ẩn bộ lọc CDC"}
            </button>
          </div>
        </div>
        <div className="applied-filters">
          <span>
            Đã áp dụng · {windowMinutes} phút · cập nhật ngay khi chọn
          </span>
          {merchant && (
            <button onClick={() => apply({ merchant_id: "", store_id: "" })}>
              Merchant {merchant} ×
            </button>
          )}
          {store && (
            <button onClick={() => apply({ store_id: "" })}>
              Cửa hàng {store} ×
            </button>
          )}
          <button
            onClick={() =>
              apply({ window_minutes: "15", merchant_id: "", store_id: "" })
            }
          >
            Đặt lại phạm vi CDC
          </button>
        </div>
        <div
          className="cdc-filter-fields"
          id="cdc-filter-fields"
          hidden={collapsed}
        >
          <label>
            Cửa sổ CDC
            <select
              aria-label="Cửa sổ phân tích CDC"
              value={windowMinutes}
              onChange={(e) => {
                setMetric("");
                apply({ window_minutes: e.target.value });
              }}
            >
              {[5, 15, 60].map((value) => (
                <option key={value} value={value}>
                  {value} phút
                </option>
              ))}
            </select>
          </label>
          <label>
            Merchant
            <select
              aria-label="Merchant CDC"
              value={merchant}
              onChange={(e) =>
                apply({ merchant_id: e.target.value, store_id: "" })
              }
            >
              <option value="">Tất cả merchant CDC</option>
              {merchants.map((id) => (
                <option key={id} value={id}>
                  {identityLabel(id, merchantNames)}
                </option>
              ))}
            </select>
          </label>
          {tab !== "merchant" && (
            <label>
              Cửa hàng
              <select
                aria-label="Cửa hàng CDC"
                value={store}
                onChange={(e) => apply({ store_id: e.target.value })}
              >
                <option value="">Tất cả cửa hàng CDC</option>
                {stores.map((id) => (
                  <option key={id} value={id}>
                    {identityLabel(id, storeNames)}
                  </option>
                ))}
              </select>
            </label>
          )}
        </div>
        <p>{scope} · Asia/Ho_Chi_Minh. Cửa sổ CDC độc lập với kỳ Gold batch.</p>
      </section>
      <details className="panel cdc-diagnostics">
        <summary>Trạng thái nguồn và phạm vi CDC</summary>
        <CdcProducer producer={data?.producer} />
      </details>
      {request.error ? (
        <div className="feedback error" role="alert">
          Không tải được phân tích CDC: {request.error}
          <button onClick={() => setRefresh((v) => v + 1)}>Thử lại CDC</button>
        </div>
      ) : !data ? (
        <p className="loading" role="status">
          Đang tải phân tích CDC…
        </p>
      ) : data.status === "unavailable" || !data.summary ? (
        <div className="feedback warning" role="status">
          {data.message || "Phân tích CDC chưa sẵn sàng."}
        </div>
      ) : (
        <>
          <div
            className={`feedback ${data.status === "stale" ? "warning" : ""}`}
            role="status"
          >
            <strong>
              {data.status === "stale" ? "Dữ liệu CDC đã cũ" : "CDC mới"}
            </strong>{" "}
            · Event mới nhất {local(data.latest_event_at)} · Projection{" "}
            {local(data.projection_updated_at)} · Tuổi watermark{" "}
            {data.lag_seconds ?? "—"} giây
          </div>
          <div className={`metric-grid metrics-${tab}`}>
            {metricKeys[tab].map((key) => (
              <MetricCard
                key={key}
                metric={key}
                value={data.summary![key]}
                scope={scope}

                description={
                  key === "merchants"
                    ? "Số merchant có PAYMENT hoặc hoàn tiền thành công trong cửa sổ CDC."
                    : undefined
                }
                label={
                  key === "merchants" ? "Merchant có giao dịch CDC" : undefined
                }
              />
            ))}
          </div>
          {data.summary.txn_count === 0 &&
            data.summary.failed_txn_count === 0 &&
            data.summary.refund_count === 0 && (
              <p className="empty">
                Chưa có giao dịch phù hợp trong cửa sổ CDC.
              </p>
            )}
          <section className="panel cdc-analysis-chart">
            <div className="analysis-controls">
              <label>
                Chỉ số biểu đồ CDC
                <select
                  aria-label="Chỉ số biểu đồ CDC"
                  value={metric}
                  onChange={(e) => setMetric(e.target.value)}
                >
                  <option value="">Doanh thu / ròng</option>
                  {[
                    "revenue",
                    "net_revenue",
                    "txn_count",
                    "failed_txn_count",
                    "success_rate",
                  ].map((k) => (
                    <option key={k} value={k}>
                      {labels[k]}
                    </option>
                  ))}
                </select>
              </label>
            </div>
            <div className="panel-heading chart-panel-heading">
              <div>
                <h2>
                  {tab === "merchant"
                    ? "Merchant dẫn đầu theo doanh thu · CDC"
                    : `${screens[tab].chart} · CDC`}
                </h2>
                <p>
                  {tab === "merchant"
                    ? `${topMerchants.length} merchant trong phạm vi CDC · tối đa 10 theo doanh thu; không phải hạng MCC Gold.`
                    : "Doanh thu = PAYMENT thành công; doanh thu ròng trừ hoàn tiền thành công."}
                </p>
              </div>
            </div>
            <Chart
              title={
                tab === "merchant"
                  ? "Merchant theo doanh thu CDC"
                  : "Diễn biến doanh thu CDC"
              }
              rows={tab === "merchant" ? topMerchants : trend}
              x={tab === "merchant" ? "merchant_id" : "time_bucket"}
              series={tab === "merchant" ? [metric || "revenue"] : metricSeries}
              bar={tab === "merchant"}
              maxBarSize={tab === "merchant" ? 64 : undefined}
              xLabels={tab === "merchant" ? merchantNames : undefined}
              contextColumns={
                tab === "merchant" ? ["merchant_name"] : undefined
              }
              scope={`${scope} · ${data.status}`}
              labelOverrides={{
                time_bucket: "Giờ (VN)",
                merchant_name: "Tên merchant",
              }}
            />
          </section>
          <section className="panel cdc-analysis-table">
            <div className="panel-heading">
              <div>
                <h2>
                  {tab === "sales"
                    ? "Doanh thu cửa hàng · CDC"
                    : "Merchant theo doanh thu · CDC"}
                </h2>
                <p>
                  {sorted.length} dòng · {scope}
                </p>
              </div>
              <div className="actions">
                <label>
                  Sắp xếp
                  <select
                    aria-label="Sắp xếp CDC"
                    value={sort}
                    onChange={(e) => apply({ cdc_sort: e.target.value })}
                  >
                    {sortOptions.map((key) => (
                      <option key={key} value={key}>
                        {labels[key]} ↓
                      </option>
                    ))}
                  </select>
                </label>
                <button onClick={download} disabled={!shown.length}>
                  CSV trang CDC
                </button>
              </div>
            </div>
            <div className="table-scroll">
              <table className="cdc-analytics-table">
                <thead>
                  <tr>
                    {keys.map((key) => (
                      <th
                        key={key}
                        className={
                          key.endsWith("_id") || key.endsWith("_name")
                            ? undefined
                            : "numeric"
                        }
                      >
                        {(
                          {
                            merchant_name: "Tên merchant",
                            store_name: "Tên cửa hàng",
                          } as Record<string, string>
                        )[key] ||
                          labels[key] ||
                          key}
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {shown.map((row, i) => (
                    <tr key={i}>
                      {keys.map((key) => (
                        <td
                          key={key}
                          className={
                            key.endsWith("_id") || key.endsWith("_name")
                              ? undefined
                              : "numeric"
                          }
                        >
                          {key === "merchant_id" ? (
                            <>
                              <button
                                className="text-button"
                                onClick={() =>
                                  apply({
                                    merchant_id: String(row[key]),
                                    store_id: "",
                                  })
                                }
                              >
                                {String(row[key])}
                              </button>
                              {row.catalog_source === "baseline_copy" && (
                                <>
                                  <span aria-hidden="true"> · </span>
                                  <Link
                                    href={`/merchants/${encodeURIComponent(String(row[key]))}`}
                                    aria-label={`Hồ sơ batch ${String(row[key])}`}
                                    className="text-button"
                                  >
                                    Hồ sơ batch ↗
                                  </Link>
                                </>
                              )}
                              {row.catalog_source === "isolated_demo" && (
                                <small> · Demo cũ</small>
                              )}
                            </>
                          ) : (
                            format(key, row[key])
                          )}
                        </td>
                      ))}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <div className="pagination">
              <span>
                Trang {current}/{Math.max(1, Math.ceil(sorted.length / 25))}
              </span>
              <div>
                <button
                  disabled={current <= 1}
                  onClick={() => apply({ cdc_page: String(current - 1) })}
                >
                  ← Trước
                </button>
                <button
                  disabled={current * 25 >= sorted.length}
                  onClick={() => apply({ cdc_page: String(current + 1) })}
                >
                  Sau →
                </button>
              </div>
            </div>
          </section>
        </>
      )}
    </>
  );
}
