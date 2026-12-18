"use client";
import { usePanelState } from "@/lib/panel-state";
import { CaseQueue } from "./case-queue";
import { AlertInvestigation } from "./alert-investigation";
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
import { useEffect, useRef, useState } from "react";
import { Chart } from "./charts";
import { ModelEvaluationPanel, type ModelEvaluation } from "./model-evaluation";
import {
  ClusterProfiles,
  ClusterScatter,
  ForecastPanel,
  Heatmap,
  PeerPanel,
  type Profile,
  type Segment,
  type Forecast,
} from "./insight-details";
import { csv } from "@/lib/format";
import { saveBlob } from "@/lib/chart-export";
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
  segment?: Segment;
  eligible_status?: string;
  duration_days?: number;
  first_date?: string;
};
type Result = {
  view?: string;
  evaluation?: ModelEvaluation;
  status: string;
  run_id: string;
  model_version?: string;
  deep_learning?: { architecture: number[]; promoted: boolean; reason: string };
  data_date?: string;
  data_start?: string;
  rows?: Insight[];
  count?: number;
  counts?: { kind: string; n: number }[];
  merchants_to_review?: number;
  segmentation?: {
    groups: {
      cluster_id: number;
      label: string;
      size: number;
      profile?: Profile;
      revenue_total?: string;
    }[];
  };
};
export function Insights({ merchantId }: { merchantId?: string }) {
  const [exporting, setExporting] = useState(false);
  const [exportError, setExportError] = useState("");
  const [investigation, setInvestigation] = useState<Insight>();
  const [cohortResult, setCohortResult] = useState<{
    key: string;
    rows: Insight[];
  }>();
  const [cohortError, setCohortError] = useState("");
  const [trendResult, setTrendResult] = useState<{
    key: string;
    rows: Row[];
  }>();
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
  const [collapsed, toggleCollapsed] = usePanelState("mp-filters-insights");
  const [draft, setDraft] = useState({
    start: "2026-11-01",
    end: "2026-11-30",
    mcc: "",
    merchant: "",
    severity: "",
  });
  const [refresh, setRefresh] = useState(0);
  const [kind, setKind] = useState("alerts");
  const views = [
    { id: "alerts", label: "Cảnh báo" },
    { id: "segments", label: "Phân nhóm" },
    { id: "forecasts", label: "Dự báo" },
    { id: "evaluation", label: "Đánh giá model", badge: "ML / DL" },
  ];
  const [severity, setSeverity] = useState("");
  const [mcc, setMcc] = useState("");
  const [merchant, setMerchant] = useState("");
  const [start, setStart] = useState("2026-11-01");
  const [end, setEnd] = useState("2026-11-30");
  const [sort, setSort] = useState("date");
  const [page, setPage] = useState(1);
  const [metadata, setMetadata] = useState<Result>();
  const [dataState, setData] = useState<Result>();
  useEffect(() => {
    if (merchantId) return;
    const sync = () => {
      const view = new URLSearchParams(window.location.search).get("view");
      setKind(
        view && ["alerts", "segments", "forecasts", "evaluation"].includes(view)
          ? view
          : "alerts",
      );
      const params = new URLSearchParams(window.location.search);
      const next = {
        start: params.get("start") || "2026-11-01",
        end: params.get("end") || "2026-11-30",
        mcc: params.get("mcc_code") || "",
        merchant: params.get("merchant_id") || "",
        severity: params.get("severity") || "",
      };
      setStart(next.start);
      setEnd(next.end);
      setMcc(next.mcc);
      setMerchant(next.merchant);
      setSeverity(next.severity);
      setDraft(next);
      setPage(Math.max(1, Number(params.get("page")) || 1));
      setSort(params.get("sort") || "date");
    };
    sync();
    window.addEventListener("popstate", sync);
    return () => window.removeEventListener("popstate", sync);
  }, [merchantId]);
  const writeUrl = (values: Record<string, string>) => {
    const params = new URLSearchParams(window.location.search);
    for (const [key, value] of Object.entries(values)) {
      if (value) params.set(key, value);
      else params.delete(key);
    }
    window.history.pushState(null, "", `/insights?${params}`);
  };
  const applyScope = (values: Partial<typeof draft>) => {
    const next = { start, end, mcc, merchant, severity, ...values };
    setStart(next.start);
    setEnd(next.end);
    setMcc(next.mcc);
    setMerchant(next.merchant);
    setSeverity(next.severity);
    setDraft(next);
    setPage(1);
    writeUrl({
      start: next.start,
      end: next.end,
      mcc_code: next.mcc,
      merchant_id: next.merchant,
      severity: next.severity,
      page: "1",
    });
  };
  const cohortKey = JSON.stringify([
    metadata?.run_id,
    mcc,
    merchant,
    start,
    end,
    severity,
  ]);
  const alertTrend = trendResult?.key === cohortKey ? trendResult.rows : [];
  const cohort = cohortResult?.key === cohortKey ? cohortResult.rows : [];
  const data = dataState?.view === kind ? dataState : undefined;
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
          setData({ ...meta, view: kind });
          return;
        }
        const params = new URLSearchParams({
          run_id: meta.run_id,
          page: String(page),
          sort,
        });
        if (!merchantId && kind !== "evaluation") {
          params.set("start", start);
          params.set("end", end);
          if (severity && kind === "alerts") params.set("severity", severity);
          if (mcc) params.set("mcc_code", mcc);
          if (merchant && kind !== "forecasts")
            params.set("merchant_id", merchant);
        }
        const url = merchantId
          ? `/api/merchant/${encodeURIComponent(merchantId)}/insights`
          : `/api/insights/${kind}`;
        const result = await read(`${url}?${params}`);
        if (!controller.signal.aborted) setData({ ...result, view: kind });
      } catch (e) {
        if (!controller.signal.aborted)
          setError(e instanceof Error ? e.message : "Không tải được insight");
      }
    }
    void load();
    return () => controller.abort();
  }, [
    kind,
    severity,
    mcc,
    start,
    end,
    page,
    merchantId,
    refresh,
    sort,
    merchant,
  ]);
  useEffect(() => {
    if (
      !metadata?.run_id ||
      merchantId ||
      !["segments", "alerts"].includes(kind)
    )
      return;
    const c = new AbortController();

    const params = new URLSearchParams({ run_id: metadata.run_id, start, end });
    if (mcc) params.set("mcc_code", mcc);
    if (merchant) params.set("merchant_id", merchant);
    if (severity && kind === "alerts") params.set("severity", severity);
    const endpoint = kind === "segments" ? "segments-all" : "alert-trend";
    fetch(`/api/insights/${endpoint}?${params}`, { signal: c.signal })
      .then(async (r) => {
        const b = await r.json();
        if (!r.ok || b.status === "unavailable")
          throw Error(b.error || "Không tải được toàn bộ phạm vi");
        return b;
      })
      .then((b) => {
        if (kind === "segments")
          setCohortResult({ key: cohortKey, rows: b.rows });
        else setTrendResult({ key: cohortKey, rows: b.rows });
      })
      .catch((e) => {
        if (!c.signal.aborted) {
          setCohortResult(undefined);
          setTrendResult(undefined);
          setCohortError(e.message);
        }
      });
    return () => c.abort();
  }, [
    metadata?.run_id,
    merchantId,
    kind,
    mcc,
    merchant,
    start,
    end,
    cohortKey,
    severity,
  ]);
  const exportScope = async () => {
    setExporting(true);
    setExportError("");
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 120000);
    try {
      if (total > 50000) throw Error("Quá 50.000 dòng, hãy thu hẹp bộ lọc");
      const params = new URLSearchParams({
        run_id: data!.run_id,
        start,
        end,
        sort,
      });
      if (mcc) params.set("mcc_code", mcc);
      if (merchant) params.set("merchant_id", merchant);
      if (severity && kind === "alerts") params.set("severity", severity);
      const rows: Row[] = [];
      for (let n = 1; n <= Math.ceil(total / 50); n++) {
        params.set("page", String(n));
        const response = await fetch(`/api/insights/${kind}?${params}`, {
          signal: controller.signal,
        });
        const body = await response.json();
        if (
          !response.ok ||
          body.run_id !== data!.run_id ||
          body.count !== total
        )
          throw Error("Run thay đổi hoặc không xuất được dữ liệu");
        rows.push(
          ...body.rows.map((r: Insight) =>
            Object.fromEntries(
              Object.entries(r).filter(
                ([, v]) => v == null || typeof v !== "object",
              ),
            ),
          ),
        );
      }
      saveBlob(
        new Blob([csv(rows)], { type: "text/csv;charset=utf-8" }),
        `insights-${kind}-all.csv`,
      );
    } catch (e) {
      setExportError(
        e instanceof Error ? e.message : "Không xuất được phạm vi",
      );
    } finally {
      clearTimeout(timer);
      setExporting(false);
    }
  };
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
      (r.metric === "revenue" ||
      r.metric === "pos_difference" ||
      r.reason?.startsWith("REVENUE")
        ? " ₫"
        : "")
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
    POS_MISSING_IN_CORE: "POS thiếu phía Core",
    POS_MISSING_IN_SWITCH: "POS thiếu phía Switch",
    POS_AMOUNT_MISMATCH: "POS lệch số tiền",
  };
  const palette = ["#22d3ee", "#fbbf24", "#c4b5fd", "#34d399"];
  return (
    <section
      className={`insights-workspace insights-view-${kind}`}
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
        <div className="insights-heading-actions">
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
                    Các tín hiệu cùng loại ở những ngày liên tiếp được gộp thành
                    một sự kiện. Cảnh báo giúp chọn merchant cần kiểm tra. Điểm
                    bất thường thể hiện mức lệch so với tham chiếu; hiệu quả
                    trên dữ liệu gốc chưa có nhãn xác nhận.
                  </p>
                </section>
              )}
              {kind === "forecasts" && (
                <section>
                  <h2>Cách đọc dự báo</h2>
                  <p>
                    Dự báo điểm theo snapshot lịch sử. Chưa hiển thị khoảng dự
                    báo vì chưa có hiệu chỉnh độ bao phủ phù hợp.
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
                    . Kết quả được đánh giá trên fixture kiểm soát và holdout
                    theo thời gian.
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
                  . Các số tổng quan áp dụng cho toàn bộ snapshot, bảng dữ liệu
                  áp dụng bộ lọc đang chọn.
                </p>
              </section>
            </div>
          </details>
          <button onClick={() => setRefresh(refresh + 1)} disabled={loading}>
            <RefreshCw size={15} className={loading ? "insights-spin" : ""} />{" "}
            Tải lại insight
          </button>
        </div>
      </header>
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
              {metadata?.segmentation?.groups.length || "—"} nhóm hành vi kinh
              doanh
            </p>
          </article>
        </div>
      )}
      {!merchantId && (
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
                writeUrl({ view: view.id, page: "1", sort: "date" });
                setKind(view.id);
                setPage(1);
                setSort("date");
              }}
            >
              {view.label}
              {view.badge && <small>{view.badge}</small>}
            </a>
          ))}
        </nav>
      )}
      {!merchantId && kind !== "evaluation" && (
        <form
          className="panel insights-filters"
          onSubmit={(e) => {
            e.preventDefault();
            applyScope({
              ...draft,
              mcc: draft.mcc.trim(),
              merchant: draft.merchant.trim(),
            });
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
              onClick={() => toggleCollapsed()}
            >
              {collapsed ? <ChevronDown size={15} /> : <ChevronUp size={15} />}
              {collapsed ? "Hiện bộ lọc" : "Thu gọn"}
            </button>
          </div>
          <div
            className="applied-filters"
            aria-label="Bộ lọc insight đã áp dụng"
          >
            <span>
              Đã áp dụng · {start} → {end}
            </span>
            {(
              [
                ["mcc", mcc],
                ["merchant", merchant],
                ["severity", severity],
              ] as const
            )
              .filter(([, value]) => value)
              .map(([key, value]) => (
                <button
                  type="button"
                  key={key}
                  onClick={() => applyScope({ [key]: "" })}
                >
                  {key === "mcc"
                    ? "MCC"
                    : key === "merchant"
                      ? "Merchant"
                      : "Mức độ"}{" "}
                  · {value} ×
                </button>
              ))}
            <button
              type="button"
              onClick={() =>
                applyScope({
                  start: "2026-11-01",
                  end: "2026-11-30",
                  mcc: "",
                  merchant: "",
                  severity: "",
                })
              }
            >
              Đặt lại bộ lọc
            </button>
            {JSON.stringify(draft) !==
              JSON.stringify({ start, end, mcc, merchant, severity }) && (
              <strong role="status">Có thay đổi chưa áp dụng</strong>
            )}
          </div>
          <details className="advanced-switch">
            <summary>Bộ lọc nâng cao</summary>
          </details>
          <div
            className="filter-grid insights-filter-grid"
            id="insights-filter-fields"
            hidden={collapsed}
          >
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
            <label className="advanced-field">
              Ngành MCC
              <input
                aria-label="Ngành MCC"
                placeholder="Tất cả ngành"
                maxLength={12}
                value={draft.mcc}
                onChange={(e) => setDraft({ ...draft, mcc: e.target.value })}
              />
            </label>
            {kind !== "forecasts" && (
              <label className="advanced-field">
                Mã merchant
                <input
                  aria-label="Mã merchant"
                  placeholder="Ví dụ M000025"
                  maxLength={64}
                  value={draft.merchant}
                  onChange={(e) =>
                    setDraft({ ...draft, merchant: e.target.value })
                  }
                />
              </label>
            )}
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
            <label>
              Sắp xếp
              <select
                aria-label="Sắp xếp"
                value={sort}
                onChange={(e) => {
                  setSort(e.target.value);
                  writeUrl({ sort: e.target.value, page: "1" });
                  setPage(1);
                }}
              >
                <option value="date">Ngày mới nhất</option>
                <option value="merchant">Mã merchant</option>
                {kind === "alerts" && (
                  <option value="severity">Mức ưu tiên</option>
                )}
                {kind === "segments" && (
                  <>
                    <option value="revenue">Doanh thu giảm dần</option>
                    <option value="growth">Tăng trưởng giảm dần</option>
                  </>
                )}
              </select>
            </label>
            <button className="primary" type="submit">
              Áp dụng bộ lọc
            </button>
          </div>
        </form>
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
        <>
          <ClusterProfiles groups={metadata.segmentation.groups} />
          <div className="insights-dual-charts">
            <Chart
              bar
              showTitle
              title="Đóng góp doanh thu 30 ngày trước"
              rows={metadata.segmentation.groups.map((g) => ({
                group: `Nhóm ${g.cluster_id + 1}`,
                revenue_total: g.revenue_total || null,
              }))}
              x="group"
              series={["revenue_total"]}
              labelOverrides={{ revenue_total: "Doanh thu" }}
            />
          </div>
        </>
      )}
      {!merchantId && kind === "segments" && !!data?.rows?.length && (
        <ClusterScatter
          key={`${mcc}-${merchant}-${start}-${end}-${data.run_id}`}
          rows={cohort}
        />
      )}
      {cohortError && <p role="alert">{cohortError}</p>}
      {!merchantId && kind === "alerts" && alertTrend.length > 0 && (
        <Chart
          showTitle
          bar
          title="Merchant có cảnh báo theo ngày và mức độ"
          scope="Đếm riêng merchant theo từng mức độ; một merchant có thể xuất hiện ở nhiều mức độ cùng ngày"
          rows={alertTrend}
          x="data_date"
          series={["high", "medium", "low"]}
          labelOverrides={{ high: "Cao", medium: "Trung bình", low: "Thấp" }}
        />
      )}
      {!merchantId && kind === "alerts" && metadata?.run_id && (
        <CaseQueue runId={metadata.run_id} onOpen={setInvestigation} />
      )}
      {investigation && metadata?.run_id && (
        <AlertInvestigation
          alert={investigation}
          runId={metadata.run_id}
          onClose={() => setInvestigation(undefined)}
        />
      )}
      {!merchantId && kind === "forecasts" && data?.rows && (
        <ForecastPanel rows={data.rows as unknown as Forecast[]} />
      )}
      {!merchantId && kind !== "forecasts" && !!data?.rows?.length && (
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
            <button disabled={exporting} onClick={exportScope}>
              {exporting ? "Đang xuất…" : "CSV toàn bộ bộ lọc"}
            </button>
            <button
              onClick={() => {
                const rows = (data.rows || []).map(
                  (r) =>
                    Object.fromEntries(
                      Object.entries(r).filter(
                        ([, v]) => v == null || typeof v !== "object",
                      ),
                    ) as Row,
                );
                saveBlob(
                  new Blob([csv(rows)], { type: "text/csv;charset=utf-8" }),
                  `insights-${kind}-page-${page}.csv`,
                );
              }}
            >
              Tải CSV trang này
            </button>
          </div>
          {exportError && <p role="alert">{exportError}</p>}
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
                        <button
                          className="insights-signal text-button"
                          onClick={() => setInvestigation(r)}
                        >
                          {r.reason?.endsWith("DROP") ||
                          r.reason === "ACTIVITY_GAP" ? (
                            <ArrowDownRight size={16} />
                          ) : (
                            <ArrowUpRight size={16} />
                          )}{" "}
                          {reasons[r.reason || ""] || r.reason}
                          {(r.duration_days || 0) > 1 && (
                            <small> · {r.duration_days} ngày</small>
                          )}
                        </button>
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
                onClick={() => {
                  setPage(page - 1);
                  writeUrl({ page: String(page - 1) });
                }}
              >
                <ChevronLeft size={15} />
              </button>
              <span>
                Trang <strong>{page}</strong> / {pages}
              </span>
              <button
                aria-label="Trang sau"
                disabled={page >= pages || loading}
                onClick={() => {
                  setPage(page + 1);
                  writeUrl({ page: String(page + 1) });
                }}
              >
                <ChevronRight size={15} />
              </button>
            </div>
          </footer>
        </section>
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
    <Link className="insights-review-link" href="/insights?view=alerts">
      <span>
        {data?.merchants_to_review === undefined
          ? "Xem Phân tích merchant"
          : `${data.merchants_to_review.toLocaleString("vi-VN")} merchant cần kiểm tra`}
        {data?.data_date && <small> · Snapshot {data.data_date}</small>}
      </span>
      <ChevronRight size={16} aria-hidden="true" />
    </Link>
  );
}
