"use client";
import { usePanelState } from "@/lib/panel-state";
import { MerchantComparison } from "./merchant-comparison";
import { ReportInfo } from "./report-info";
import { InsightsSummary } from "./insights";
import { useRouter, useSearchParams } from "next/navigation";
import { useState } from "react";
import { RefreshCw } from "lucide-react";
import { useQuery } from "@/lib/api";
import { normalize, query } from "@/lib/filters";
import { labels, metricKeys, names, routes, screens } from "@/lib/screens";
import type { Filters, Metadata, Report, Row, Tab } from "@/lib/types";
import { FilterBar } from "./filters";
import { MetricCard } from "./metric-dialog";
import { Chart } from "./charts";
import { DataTable } from "./data-table";
import { RealtimePanel } from "./realtime-panel";
import { AnalyticsSource } from "./analytics-source";
import { CdcAnalytics } from "./cdc-analytics";
export function Dashboard({ tab }: { tab: Tab }) {
  const search = useSearchParams();
  const supported = ["overview", "sales", "merchant"].includes(tab);
  const source = supported && search.get("source") === "cdc" ? "cdc" : "batch";
  return (
    <>
      {supported && <AnalyticsSource tab={tab} source={source} />}
      {source === "cdc" ? (
        <CdcAnalytics tab={tab} />
      ) : (
        <BatchDashboard tab={tab} />
      )}
    </>
  );
}
function BatchDashboard({ tab }: { tab: Tab }) {
  const router = useRouter(),
    search = useSearchParams();
  const [refresh, setRefresh] = useState(0),
    [chartMetric, setMetric] = useState(""),
    [selected, setSelected] = useState(""),
    [message, setMessage] = useState("");
  const [chartMode, setChartMode] = useState("revenue");
  const [filtersCollapsed, toggleFilters] = usePanelState(`mp-filters-${tab}`);
  const [compareIds, setCompareIds] = useState<string[]>([]);
  const metadata = useQuery<Metadata>("/api/metadata", refresh);
  const normalized = metadata.data
    ? normalize(tab, new URLSearchParams(search.toString()), metadata.data)
    : null;
  const filters = normalized?.filters;
  const metric =
    tab === "merchant"
      ? filters?.sort === "growth_pct_asc"
        ? "decline"
        : ["growth", "growth_pct_desc"].includes(filters?.sort || "")
          ? "growth_pct"
          : "revenue"
      : chartMetric;
  const customMerchantSort =
    tab === "merchant" &&
    ![
      "revenue",
      "revenue_desc",
      "growth",
      "growth_pct_desc",
      "growth_pct_asc",
    ].includes(filters?.sort || "revenue");
  const request = useQuery<Report>(
    filters ? `/api/dashboard/${tab}?${query(filters)}` : null,
    refresh,
  );
  const data = request.data;
  const config = screens[tab];
  const summary = data?.summary[0] || {};
  const apply = (values: Filters, replace = false) => {
    if (!filters) return;
    const next = { ...filters, ...values };
    for (const k of Object.keys(next)) if (!next[k]) delete next[k];
    router[replace ? "replace" : "push"](`${routes[tab]}?${query(next)}`, {
      scroll: false,
    });
  };
  const selectRegion = (row: Row) =>
    apply(
      row.geo_level === "PROVINCE"
        ? {
            province_code: String(row.geo_code),
            geo_level: "DISTRICT",
            geo_code: "",
            page: "1",
          }
        : { geo_code: String(row.geo_code), page: "1" },
    );
  const selectDay = (row: Row) => {
    const day = String(row.txn_date);
    if (
      tab === "sales" &&
      !metadata.data?.periods.some(
        (p) =>
          p.period_type === "D" &&
          p.period_start === day &&
          p.period_end === day,
      )
    ) {
      setMessage("Chưa có kỳ Gold ngày tương ứng; giữ nguyên phạm vi.");
      return;
    }
    apply({ start: day, end: day, period_type: "D", page: "1" });
  };
  const scope = filters ? `${filters.start} → ${filters.end}` : "";
  const error = metadata.error || request.error;
  const covered = data?.coverage?.some(
    (c) =>
      c.is_complete === false ||
      c.current_complete === false ||
      c.previous_complete === false,
  );
  const trendable =
    tab === "pos"
      ? ["core_amount", "switch_amount", "diff_amount", "absolute_group_diff"]
      : [
          "revenue",
          "net_revenue",
          "txn_count",
          "failed_txn_count",
          "success_rate",
          "refund_amount",
          "refund_rate",
          "pos_txn_count",
          "qr_txn_count",
        ];
  const series = trendable.includes(metric)
    ? [metric]
    : tab === "pos"
      ? ["absolute_group_diff"]
      : ["revenue", "net_revenue"];
  const trendTitles: Record<string, string> = {
    revenue: "Diễn biến doanh thu",
    net_revenue: "Diễn biến doanh thu ròng",
    txn_count: "Diễn biến giao dịch thành công",
  };
  const chartTitle =
    ["overview", "sales"].includes(tab) && series.length === 1
      ? trendTitles[series[0]] || config.chart
      : config.chart;
  const provinceName =
    metadata.data?.provinces.find(
      (row) => String(row.province_code) === filters?.province_code,
    )?.province_name || filters?.province_code;
  const regionLevelName =
    filters?.geo_level === "DISTRICT"
      ? "Quận / huyện"
      : filters?.geo_level === "BRANCH"
        ? "Chi nhánh"
        : "Tỉnh / thành";
  const selectedRegion =
    [...(data?.chart || []), ...(data?.rows || [])].find(
      (row) => String(row.geo_code) === filters?.geo_code,
    )?.geo_name || filters?.geo_code;
  const showRegionPath =
    tab === "region" &&
    filters &&
    (filters.geo_level !== "PROVINCE" ||
      filters.province_code ||
      filters.geo_code);
  const regionRows =
    metric === "growth_pct" ? data?.region_growth : data?.chart;
  const mainChartTitle =
    tab === "region"
      ? `${metric === "txn_count" ? "GD thành công" : metric === "growth_pct" ? "Tăng trưởng" : "Doanh thu"} · ${regionRows?.length ?? 0} khu vực trong phạm vi`
      : tab === "merchant"
        ? metric === "decline"
          ? "Merchant suy giảm trong phạm vi"
          : metric === "growth_pct"
            ? "Merchant tăng trưởng trong phạm vi"
            : "Merchant dẫn đầu doanh thu trong phạm vi"
        : chartTitle;
  const chartScope = [
    names[tab],
    scope,
    ...Object.entries(filters || {})
      .filter(
        ([key]) =>
          !["start", "end", "period_type", "sort", "page"].includes(key),
      )
      .map(([key, value]) => `${labels[key] || key}: ${value}`),
    tab === "merchant" ? "Top 10 merchant trong toàn bộ phạm vi lọc" : "",
    data?.summary[0]?.data_cob_dt
      ? `cob_dt ${data.summary[0].data_cob_dt}`
      : "",
  ]
    .filter(Boolean)
    .join(" · ");
  return (
    <>
      <div className="page-heading">
        <div>
          <p className="eyebrow">
            PHÂN TÍCH / {names[tab].toLocaleUpperCase("vi")}
          </p>
          <h1>{config.title}</h1>
          <p>{config.subtitle}</p>
          {data && (
            <p className="source-meta">
              Gold batch · Ngày dữ liệu {String(summary.data_cob_dt || "—")} ·
              Cập nhật{" "}
              {data.freshness
                .map((row) => row.gold_updated_at)
                .filter(Boolean)
                .sort()
                .at(-1) || "Chưa xác định"}
            </p>
          )}
        </div>
        <div className="actions">
          <ReportInfo>
            <section>
              <h2>Phạm vi và cách tính</h2>
              <p>{config.note}</p>
              <p>
                Số tổng và biểu đồ áp dụng cho toàn bộ bộ lọc; bảng chi tiết
                được phân trang.
              </p>
            </section>
            {data && (
              <section>
                <h2>Dữ liệu báo cáo</h2>
                <p>
                  Ngày dữ liệu {String(data.summary[0]?.data_cob_dt || "—")} ·
                  Báo cáo tới {data.filters.end}
                </p>
                <p>
                  Độ đầy đủ dữ liệu:{" "}
                  {data.coverage?.length
                    ? covered
                      ? "Cần kiểm tra coverage"
                      : "Đủ trong phạm vi báo cáo"
                    : "Chưa có thông tin coverage"}
                </p>
                <Freshness data={data} tab={tab} />
              </section>
            )}
          </ReportInfo>
          <button
            onClick={() => {
              setRefresh((r) => r + 1);
              setMessage("");
            }}
            aria-label="Tải lại dữ liệu"
          >
            <RefreshCw size={15} /> Tải lại
          </button>
        </div>
      </div>
      {metadata.data && filters && (
        <FilterBar
          key={tab + query(filters)}
          tab={tab}
          meta={metadata.data}
          filters={filters}
          collapsed={filtersCollapsed}
          onToggle={toggleFilters}
          onApply={(v) => {
            setMessage("");
            setSelected("");
            apply(v);
          }}
        />
      )}
      {normalized?.notice && (
        <p className="feedback warning" role="status">
          {normalized.notice}
        </p>
      )}
      {message && (
        <p className="feedback" role="status">
          {message}
        </p>
      )}
      {tab === "overview" && (
        <details className="panel">
          <summary>Trạng thái CDC</summary>
          <RealtimePanel showCharts={search.get("cdc_detail") === "1"} />
        </details>
      )}
      {error ? (
        <div className="feedback error" role="alert">
          <strong>Không tải được báo cáo</strong>
          <p>{error}</p>
          <button onClick={() => setRefresh((r) => r + 1)}>Thử lại</button>
        </div>
      ) : !data ? (
        <div className="loading" role="status">
          <span className="spinner" />
          Đang kiểm tra Gold và tải báo cáo…
          <div className={`metric-grid skeleton-grid metrics-${tab}`}>
            {Array.from(
              { length: metricKeys[tab].length + Number(tab === "pos") },
              (_, i) => (
                <div key={i} />
              ),
            )}
          </div>
        </div>
      ) : (
        <>
          {covered && (
            <p className="feedback warning">
              Chưa đủ dữ liệu kỳ hiện tại hoặc kỳ trước. Chỉ số so sánh chưa đủ
              coverage được hiển thị “—”.
            </p>
          )}
          <div className="section-intro">
            <div>
              <span className="eyebrow">
                {tab === "overview"
                  ? "HOẠT ĐỘNG THANH TOÁN"
                  : tab === "sales"
                    ? "GIÁ TRỊ BÁN HÀNG & HOÀN TIỀN"
                    : "CHỈ SỐ TRONG PHẠM VI"}
              </span>
              <div className="kpi-heading-inline">
                <h2>
                  {tab === "overview"
                    ? "Nhịp kinh doanh của bạn"
                    : tab === "sales"
                      ? "Dòng tiền trong kỳ"
                      : tab === "pos"
                        ? "Kết quả đối soát"
                        : "Các chỉ số chính"}
                </h2>
                {tab === "overview" && <InsightsSummary />}
              </div>
            </div>
            <span className="scope-pill">{scope}</span>
          </div>
          <div className={`metric-grid metrics-${tab}`}>
            {tab === "pos" && (
              <MetricCard
                metric="recon_match_rate"
                label="Tỷ lệ khớp"
                value={
                  summary.txn_count != null &&
                  Number(summary.txn_count) > 0 &&
                  summary.exception_count != null
                    ? 1 -
                      Number(summary.exception_count) /
                        Number(summary.txn_count)
                    : null
                }
                scope={scope}
                description="Số bản ghi khớp / tổng số bản ghi đối soát trong phạm vi."
              />
            )}
            {metricKeys[tab].map((k) => (
              <MetricCard
                key={k}
                metric={k}
                value={summary[k]}
                label={
                  tab === "pos" && k === "txn_count" ? "GD đối soát" : undefined
                }
                scope={scope}
                description={
                  tab === "pos" && k === "txn_count"
                    ? "Số bản ghi đối soát Core/Switch trong phạm vi đã lọc; không phải số PAYMENT thành công."
                    : undefined
                }
                comparison={
                  data.comparison_coverage?.[0]?.is_complete === true &&
                  !covered &&
                  summary[k] != null &&
                  data.previous?.[0]?.[k] != null &&
                  Number(data.previous[0][k]) !== 0
                    ? `${(Number(summary[k]) / Number(data.previous[0][k]) - 1).toLocaleString("vi-VN", { style: "percent", minimumFractionDigits: 1, maximumFractionDigits: 1, signDisplay: "exceptZero" })} so kỳ trước`
                    : undefined
                }
                action={
                  tab === "pos" && k === "exception_count"
                    ? {
                        label: "Xem nhóm sai lệch",
                        onClick: () =>
                          apply({ recon_status: "EXCEPTIONS", page: "1" }),
                      }
                    : tab === "overview" && k === "pos_txn_count"
                      ? {
                          label: "Kiểm tra sai lệch POS",
                          onClick: () =>
                            router.push(
                              `/pos-reconciliation?${query({ start: filters!.start, end: filters!.end, recon_status: "EXCEPTIONS", ...(filters!.merchant_id ? { merchant_id: filters!.merchant_id } : {}) })}`,
                            ),
                        }
                      : undefined
                }
              />
            ))}
          </div>
          <div className="main-analysis">
            <section className="panel chart-panel">
              {tab === "merchant" && (
                <div className="merchant-ranking-controls">
                  <span>Xếp hạng theo</span>{" "}
                  <div className="ranking-modes" aria-label="Chế độ xếp hạng">
                    {[
                      ["revenue", "Doanh thu"],
                      ["growth_pct", "Tăng trưởng"],
                      ["decline", "Suy giảm"],
                    ].map(([key, label]) => (
                      <button
                        key={key}
                        aria-pressed={
                          metric === key || (!metric && key === "revenue")
                        }
                        onClick={() => {
                          apply({
                            sort:
                              key === "decline"
                                ? "growth_pct_asc"
                                : key === "growth_pct"
                                  ? "growth_pct_desc"
                                  : "revenue_desc",
                            page: "1",
                          });
                        }}
                      >
                        {label}
                      </button>
                    ))}
                  </div>
                </div>
              )}
              {tab !== "pos" && tab !== "merchant" && (
                <div className="analysis-controls">
                  <label>
                    Chỉ số biểu đồ
                    <select
                      aria-label="Chỉ số biểu đồ"
                      value={metric}
                      onChange={(e) => setMetric(e.target.value)}
                    >
                      <option value="">Mặc định</option>
                      {(tab === "region"
                        ? ["revenue", "txn_count", "growth_pct"]
                        : trendable
                      ).map((k) => (
                        <option key={k} value={k}>
                          {labels[k] || k}
                        </option>
                      ))}
                    </select>
                  </label>
                  {showRegionPath && (
                    <nav className="region-path" aria-label="Phạm vi khu vực">
                      <button
                        type="button"
                        onClick={() =>
                          apply({
                            geo_level: "PROVINCE",
                            geo_code: "",
                            province_code: "",
                            area: "",
                            page: "1",
                          })
                        }
                      >
                        Toàn bộ tỉnh / thành
                      </button>
                      <span aria-hidden="true">›</span>
                      {filters?.province_code && filters.geo_code && (
                        <>
                          <button
                            type="button"
                            onClick={() => apply({ geo_code: "", page: "1" })}
                          >
                            {String(provinceName)}
                          </button>
                          <span aria-hidden="true">›</span>
                        </>
                      )}
                      <span aria-current="page">
                        {filters?.geo_code
                          ? String(selectedRegion)
                          : filters?.province_code
                            ? `${provinceName}${filters.geo_level === "PROVINCE" ? "" : ` · ${regionLevelName}`}`
                            : regionLevelName}
                      </span>
                    </nav>
                  )}
                  {["overview", "sales"].includes(tab) && (
                    <label>
                      Đối chiếu
                      <select
                        aria-label="Đối chiếu"
                        value={chartMode}
                        onChange={(e) => setChartMode(e.target.value)}
                      >
                        <option value="revenue">Trong kỳ</option>
                        <option value="previous">So kỳ trước</option>
                      </select>
                    </label>
                  )}
                </div>
              )}
              <div className="panel-heading chart-panel-heading">
                <div>
                  <h2>{mainChartTitle}</h2>
                  <p>
                    {tab === "merchant"
                      ? "Top 10 trong toàn bộ phạm vi lọc · Chọn merchant để xem hồ sơ"
                      : tab === "pos"
                        ? "Chọn trạng thái để lọc"
                        : "Chọn điểm / dữ liệu biểu đồ để xem phạm vi liên quan"}
                  </p>
                  {customMerchantSort && (
                    <p className="scope-note">
                      Biểu đồ Top 10 theo doanh thu. Bảng đang dùng thứ tự sắp
                      xếp riêng.
                    </p>
                  )}
                </div>
              </div>
              {tab === "merchant" ? (
                <Chart
                  title={mainChartTitle}
                  scope={chartScope}
                  rows={
                    metric === "decline"
                      ? data.leaders_decline || []
                      : metric === "growth_pct"
                        ? data.leaders_growth || []
                        : data.chart || []
                  }
                  series={[
                    ["growth_pct", "decline"].includes(metric)
                      ? "growth_pct"
                      : "revenue",
                  ]}
                  horizontal
                  x="merchant_name"
                  pickHint="chọn merchant để xem hồ sơ"
                  bar
                  onPick={(r) => {
                    router.push(
                      `/merchants/${encodeURIComponent(String(r.merchant_id))}`,
                    );
                  }}
                />
              ) : tab === "region" ? (
                <Chart
                  title={mainChartTitle}
                  scope={chartScope}
                  rows={regionRows || []}
                  horizontal
                  series={[
                    metric === "growth_pct"
                      ? "growth_pct"
                      : metric === "txn_count"
                        ? "txn_count"
                        : "revenue",
                  ]}
                  x="geo_name"
                  bar
                  onPick={selectRegion}
                />
              ) : tab === "pos" ? (
                <Chart
                  title={mainChartTitle}
                  scope={chartScope}
                  rows={(data.chart || []).filter(
                    (r) => r.recon_status !== "MATCHED",
                  )}
                  horizontal
                  series={["txn_count"]}
                  x="recon_status"
                  labelOverrides={{ txn_count: "GD đối soát" }}
                  bar
                  onPick={(r) =>
                    apply({ recon_status: String(r.recon_status), page: "1" })
                  }
                />
              ) : (
                <Chart
                  title={mainChartTitle}
                  scope={chartScope}
                  rows={(data.chart || []).map((r) => ({
                    ...r,
                    previous_revenue:
                      data.comparison_coverage?.[0]?.is_complete === true &&
                      !covered
                        ? (data.previous_chart?.find(
                            (prior) =>
                              prior.txn_date ===
                              new Date(
                                Date.parse(String(r.txn_date)) -
                                  ((Date.parse(filters!.end) -
                                    Date.parse(filters!.start)) /
                                    86400000 +
                                    1) *
                                    86400000,
                              )
                                .toISOString()
                                .slice(0, 10),
                          )?.revenue ?? null)
                        : null,
                  }))}
                  series={
                    chartMode === "previous"
                      ? ["revenue", "previous_revenue"]
                      : series
                  }
                  labelOverrides={{ previous_revenue: "Doanh thu kỳ trước" }}
                  x="txn_date"
                  onPick={selectDay}
                />
              )}
            </section>
          </div>
          {tab === "sales" && (
            <Chart
              scope={chartScope}
              showTitle
              title="Diễn biến tiền hoàn"
              rows={data.chart || []}
              x="txn_date"
              series={["refund_amount"]}
            />
          )}
          {tab === "pos" && (
            <section className="panel">
              <div className="analysis-controls">
                <label>
                  Chỉ số biểu đồ
                  <select
                    value={series[0]}
                    onChange={(e) => setMetric(e.target.value)}
                  >
                    {trendable.map((key) => (
                      <option key={key} value={key}>
                        {labels[key]}
                      </option>
                    ))}
                  </select>
                </label>
              </div>
              <div className="panel-heading chart-panel-heading">
                <div>
                  <h2>Diễn biến đối soát theo ngày</h2>
                  <p>{labels[series[0]]} · Chọn ngày để lọc báo cáo</p>
                </div>
              </div>
              <Chart
                title={`Diễn biến đối soát theo ngày · ${labels[series[0]]}`}
                scope={chartScope}
                rows={data.trend || []}
                series={series}
                x="txn_date"
                onPick={selectDay}
              />
            </section>
          )}
          <DataTable
            rows={data.rows}
            comparison={
              tab === "merchant" ? (
                <MerchantComparison
                  filters={filters!}
                  ids={compareIds}
                  rows={data.rows}
                  onChange={setCompareIds}
                />
              ) : undefined
            }
            sort={filters!.sort}
            sortColumns={metadata.data?.sort_columns?.[tab] || []}
            onSort={(column, direction) =>
              apply({ sort: `${column}_${direction}`, page: "1" })
            }
            title={config.table}
            tab={tab}
            page={Number(filters?.page || 1)}
            total={Number(data.count[0]?.total || 0)}
            compact={tab === "overview"}
            compareIds={tab === "merchant" ? compareIds : undefined}
            onCompare={
              tab === "merchant"
                ? (id) =>
                    setCompareIds((ids) =>
                      ids.includes(id)
                        ? ids.filter((value) => value !== id)
                        : ids.length < 4
                          ? [...ids, id]
                          : ids,
                    )
                : undefined
            }
            selected={selected}
            onPage={(p) => apply({ page: String(p) })}
            onRegion={selectRegion}
            onPos={(id) =>
              router.push(
                `${routes.pos}?${query({ start: filters!.start, end: filters!.end, merchant_id: id, page: "1" })}`,
              )
            }
          />
        </>
      )}
    </>
  );
}
function Freshness({ data, tab }: { data: Report; tab: Tab }) {
  const relevant: Record<Tab, string[]> = {
    overview: ["rpt_store_daily"],
    sales: ["rpt_store_daily", "rpt_store_period"],
    merchant: ["rpt_merchant_rank_mcc", "mart_merchant_360"],
    region: ["rpt_region_period"],
    pos: ["rpt_pos_recon_daily"],
  };
  const current = data.freshness.filter((r) =>
    relevant[tab].includes(r.table_name),
  );
  return (
    <details className="freshness">
      <summary>
        <span className="status-dot" />
        Gold last updated:{" "}
        {current
          .map((r) => r.gold_updated_at)
          .filter(Boolean)
          .sort()
          .at(-1) || "Chưa có snapshot"}
        <span>
          {" "}
          · cob_dt {String(data.summary[0]?.data_cob_dt || "—")} · Báo cáo tới{" "}
          {data.filters.end}
        </span>
      </summary>
      <div className="freshness-grid">
        {data.freshness.map((r) => (
          <p key={r.table_name}>
            <b>{r.table_name}</b>
            <br />
            {r.gold_updated_at || "Chưa có snapshot"}
          </p>
        ))}
      </div>
      <p>
        Thời điểm commit Iceberg khác ngày báo cáo. Các bảng không có
        transaction chung.
      </p>
    </details>
  );
}
