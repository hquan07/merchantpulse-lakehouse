"use client";
import Link from "next/link";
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
import { ReportActions } from "./report-actions";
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
    [metric, setMetric] = useState(""),
    [selected, setSelected] = useState(""),
    [message, setMessage] = useState("");
  const [filtersCollapsed, setFiltersCollapsed] = useState(false);
  const metadata = useQuery<Metadata>("/api/metadata", refresh);
  const normalized = metadata.data
    ? normalize(tab, new URLSearchParams(search.toString()), metadata.data)
    : null;
  const filters = normalized?.filters;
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
      : ["revenue", "net_revenue", "txn_count"];
  const series = trendable.includes(metric)
    ? [metric]
    : tab === "pos"
      ? ["diff_amount"]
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
  const mainChartTitle =
    tab === "region"
      ? `${metric === "txn_count" ? "GD thành công" : "Doanh thu"} · 12 khu vực dẫn đầu doanh thu`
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
    tab === "merchant"
      ? `Trang ${filters?.page || 1} · 10 merchant đầu trang`
      : "",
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
        </div>
        <div className="actions">
          <button
            onClick={() => {
              setRefresh((r) => r + 1);
              setMessage("");
            }}
            aria-label="Tải lại dữ liệu"
          >
            <RefreshCw size={15} /> Tải lại
          </button>
          <ReportActions
            path={filters ? `${routes[tab]}?${query(filters)}` : null}
          />
        </div>
      </div>
      {metadata.data && filters && (
        <FilterBar
          key={tab + query(filters)}
          tab={tab}
          meta={metadata.data}
          filters={filters}
          collapsed={filtersCollapsed}
          onToggle={() => setFiltersCollapsed((value) => !value)}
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
        <RealtimePanel showCharts={search.get("cdc_detail") === "1"} />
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
          <div className="skeleton-grid">
            {[1, 2, 3, 4].map((i) => (
              <div key={i} />
            ))}
          </div>
        </div>
      ) : (
        <>
          <Freshness data={data} tab={tab} />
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
              <h2>
                {tab === "overview"
                  ? "Nhịp kinh doanh của bạn"
                  : tab === "sales"
                    ? "Dòng tiền trong kỳ"
                    : "Các chỉ số chính"}
              </h2>
            </div>
            <span className="scope-pill">{scope}</span>
          </div>
          <div className={`metric-grid metrics-${tab}`}>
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
                onSelect={() => setMetric(k)}
                action={
                  tab === "pos" && k === "exception_count"
                    ? {
                        label: "Xem nhóm sai lệch",
                        onClick: () =>
                          apply({ recon_status: "EXCEPTIONS", page: "1" }),
                      }
                    : undefined
                }
              />
            ))}
          </div>
          <section className="panel chart-panel">
            <div className="panel-heading">
              <div>
                <h2>{mainChartTitle}</h2>
                <p>
                  {tab === "merchant"
                    ? "10 merchant đầu của trang hiện tại"
                    : tab === "pos"
                      ? "Chọn trạng thái để lọc"
                      : "Chọn điểm / dữ liệu biểu đồ để xem phạm vi liên quan"}
                </p>
              </div>
              <span className="chart-tag">
                {tab === "merchant" ? "TRANG HIỆN TẠI" : names[tab]}
              </span>
            </div>
            {tab === "merchant" ? (
              <Chart
                title={mainChartTitle}
                scope={chartScope}
                rows={data.rows.slice(0, 10)}
                series={["revenue"]}
                x="merchant_name"
                bar
                onPick={(r) => {
                  setSelected(String(r.merchant_id));
                  setMessage(
                    `Đã chọn ${r.merchant_name} trong bảng. Mở mã merchant để xem hồ sơ.`,
                  );
                }}
              />
            ) : tab === "region" ? (
              <Chart
                title={mainChartTitle}
                scope={chartScope}
                rows={data.chart || []}
                series={[metric === "txn_count" ? "txn_count" : "revenue"]}
                x="geo_name"
                bar
                onPick={selectRegion}
              />
            ) : tab === "pos" ? (
              <Chart
                title={mainChartTitle}
                scope={chartScope}
                rows={data.chart || []}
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
                rows={data.chart || []}
                series={series}
                x="txn_date"
                onPick={selectDay}
              />
            )}
          </section>
          {tab === "pos" && (
            <section className="panel">
              <div className="panel-heading">
                <h2>Diễn biến đối soát theo ngày</h2>
                <span className="chart-tag">{labels[series[0]]}</span>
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
            sort={filters!.sort}
            sortColumns={metadata.data?.sort_columns?.[tab] || []}
            onSort={(column, direction) =>
              apply({ sort: `${column}_${direction}`, page: "1" })
            }
            title={config.table}
            tab={tab}
            page={Number(filters?.page || 1)}
            total={Number(data.count[0]?.total || 0)}
            selected={selected}
            onPage={(p) => apply({ page: String(p) })}
            onRegion={selectRegion}
            onPos={(id) =>
              router.push(
                `${routes.pos}?${query({ start: filters!.start, end: filters!.end, merchant_id: id, page: "1" })}`,
              )
            }
          />
          <div className="contract">
            <span>NGUỒN & ĐỊNH NGHĨA</span>
            <p>
              {data.query_contract} · Cache phía API {data.cache_seconds}s · Chỉ
              truy vấn đọc
            </p>
            <Link href="/merchants">Khám phá merchant →</Link>
          </div>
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
