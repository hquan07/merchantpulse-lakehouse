"use client";
import { Activity, RefreshCw, SlidersHorizontal } from "lucide-react";
import { useSearchParams } from "next/navigation";
import { useState } from "react";
import { useQuery } from "@/lib/api";
import {
  defaultInsightScope,
  type InsightScope,
  readInsightScope,
} from "@/lib/insights-scope";
import { usePanelState } from "@/lib/panel-state";
import { AlertInvestigation } from "./alert-investigation";
import { CaseQueue } from "./case-queue";
import { Chart } from "./charts";
import {
  ClusterScatter,
  type Forecast,
  ForecastPanel,
  Heatmap,
  PeerPanel,
} from "./insight-details";
import type { Insight, InsightResult as Result } from "./insight-types";
import { InsightsFilters } from "./insights-filters";
import {
  InsightsContext,
  InsightsHeader,
  InsightsStats,
  InsightsTabs,
} from "./insights-header";
import { SegmentOverview } from "./insights-segments";
import { InsightsTable } from "./insights-table";
import { ModelEvaluationPanel } from "./model-evaluation";
import { useInsightCohort } from "./use-insight-cohort";
import { useInsightExport } from "./use-insight-export";
import { useInsightReport } from "./use-insight-report";

export function Insights({ merchantId }: { merchantId?: string }) {
  const latest = useQuery<Result>("/api/insights/metadata");
  if (latest.loading) return <p className="loading">Đang tải insight…</p>;
  return (
    <InsightsWorkspace
      merchantId={merchantId}
      defaults={defaultInsightScope(latest.data?.data_date)}
    />
  );
}

function writeUrl(values: Record<string, string>) {
  const params = new URLSearchParams(window.location.search);
  for (const [key, value] of Object.entries(values)) {
    if (value) params.set(key, value);
    else params.delete(key);
  }
  window.history.pushState(null, "", `/insights?${params}`);
}

const applyScope = (next: InsightScope) =>
  writeUrl({
    start: next.start,
    end: next.end,
    mcc_code: next.mcc,
    merchant_id: next.merchant,
    severity: next.severity,
    page: "1",
  });

function InsightsWorkspace({
  merchantId,
  defaults,
}: {
  merchantId?: string;
  defaults: InsightScope;
}) {
  const [investigation, setInvestigation] = useState<Insight>();
  const [collapsed, toggleCollapsed] = usePanelState("mp-filters-insights");
  const [refresh, setRefresh] = useState(0);
  const { exporting, exportError, exportAll } = useInsightExport();
  const url = useSearchParams();
  const {
    view: kind,
    scope,
    sort,
    page,
  } = merchantId
    ? { view: "alerts" as const, scope: defaults, sort: "date", page: 1 }
    : readInsightScope(url, defaults);
  const { start, end, mcc, merchant } = scope;
  const { metadata, data, error } = useInsightReport({
    kind,
    ...scope,
    page,
    merchantId,
    refresh,
    sort,
  });
  const cohort = useInsightCohort({
    runId: metadata?.run_id,
    merchantId,
    kind,
    scope,
    refresh,
  });
  const available = data && data.status !== "unavailable";
  const loading = !data && !error;
  const total = data?.count || 0;
  return (
    <section
      className={`insights-workspace insights-view-${kind}`}
      aria-label="Merchant insights"
      aria-busy={loading}
    >
      <InsightsHeader
        merchantId={merchantId}
        kind={kind}
        metadata={metadata}
        loading={loading}
        onRefresh={() => setRefresh(refresh + 1)}
      />
      <InsightsContext metadata={metadata} />
      {(data?.status === "stale" || metadata?.status === "stale") && (
        <p className="feedback warning" role="status">
          Đầu vào đã thay đổi. Kết quả này cần được tính lại.
        </p>
      )}
      {!merchantId && kind === "alerts" && (
        <InsightsStats metadata={metadata} />
      )}
      {!merchantId && (
        <InsightsTabs
          kind={kind}
          onSelect={(view) => writeUrl({ view, page: "1", sort: "date" })}
        />
      )}
      {!merchantId && kind !== "evaluation" && (
        <InsightsFilters
          kind={kind}
          scope={scope}
          defaults={defaults}
          sort={sort}
          collapsed={collapsed}
          onToggle={toggleCollapsed}
          onApply={applyScope}
          onSort={(value) => writeUrl({ sort: value, page: "1" })}
        />
      )}
      {error && (
        <div className="feedback error" role="alert">
          {error}
          <button onClick={() => setRefresh((value) => value + 1)}>
            Thử lại phân tích
          </button>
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
      {available && kind !== "evaluation" && !data.rows?.length && (
        <div className="panel insights-state">
          <SlidersHorizontal size={24} />
          <h2>Không có kết quả phù hợp</h2>
          <p>
            Thử điều chỉnh bộ lọc. Merchant có thể chưa đủ lịch sử hoặc số giao
            dịch để phân tích.
          </p>
        </div>
      )}
      {!merchantId && kind === "evaluation" && available && (
        <ModelEvaluationPanel
          key={data.run_id}
          evaluation={data.evaluation}
          runId={data.run_id}
        />
      )}
      {merchantId && data?.rows?.[0]?.series && (
        <Chart
          showTitle
          title="Doanh thu và tham chiếu"
          rows={data.rows[0].series}
          series={["revenue", "revenue_baseline", "anomaly_revenue"]}
          labelOverrides={{
            revenue: "Thực tế",
            revenue_baseline: "Tham chiếu",
            anomaly_revenue: "Doanh thu bất thường",
          }}
          x="data_date"
        />
      )}
      {merchantId && data?.rows?.[0] && (
        <PeerPanel
          snapshot={metadata?.data_date}
          segment={data.rows[0].segment}
          status={data.rows[0].eligible_status}
        />
      )}
      {!merchantId && kind === "alerts" && metadata?.run_id && (
        <Heatmap
          key={`${metadata.run_id}-${mcc}-${merchant}`}
          runId={metadata.run_id}
          mcc={mcc}
          merchant={merchant}
        />
      )}
      {!merchantId && kind === "segments" && metadata?.segmentation && (
        <SegmentOverview groups={metadata.segmentation.groups} />
      )}
      {!merchantId && kind === "segments" && !!data?.rows?.length && (
        <ClusterScatter
          key={`${mcc}-${merchant}-${start}-${end}-${data.run_id}`}
          rows={cohort.cohort}
        />
      )}
      {cohort.error && <p role="alert">{cohort.error}</p>}
      {!merchantId && kind === "alerts" && cohort.alertTrend.length > 0 && (
        <Chart
          showTitle
          bar
          title="Merchant có cảnh báo theo ngày và mức độ"
          scope="Đếm riêng merchant theo từng mức độ; một merchant có thể xuất hiện ở nhiều mức độ cùng ngày"
          rows={cohort.alertTrend}
          x="data_date"
          series={["high", "medium", "low"]}
          labelOverrides={{ high: "Cao", medium: "Trung bình", low: "Thấp" }}
        />
      )}
      {!merchantId && kind === "alerts" && (
        <CaseQueue
          runId={metadata?.run_id || ""}
          range={defaults}
          onOpen={setInvestigation}
        />
      )}
      {investigation && (
        <AlertInvestigation
          key={investigation.incident_id}
          alert={investigation}
          runId={metadata?.run_id || ""}
          onClose={() => setInvestigation(undefined)}
        />
      )}
      {!merchantId && kind === "forecasts" && data?.rows && (
        <ForecastPanel rows={data.rows as unknown as Forecast[]} />
      )}
      {!merchantId && kind !== "forecasts" && !!data?.rows?.length && (
        <InsightsTable
          kind={kind}
          rows={data.rows}
          scope={scope}
          page={page}
          total={total}
          loading={loading}
          exporting={exporting}
          exportError={exportError}
          onExport={() =>
            exportAll({ kind, runId: data.run_id, scope, sort, total })
          }
          onPage={(value) => writeUrl({ page: String(value) })}
          onOpen={setInvestigation}
        />
      )}
    </section>
  );
}
