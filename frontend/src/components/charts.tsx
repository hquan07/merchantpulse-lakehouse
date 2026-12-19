"use client";
import {
  ResponsiveContainer,
  LineChart,
  Line,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  Legend,
  ReferenceLine,
  BarChart,
  Bar,
} from "recharts";
import { useEffect, useId, useRef, useState } from "react";
import {
  Download,
  Maximize2,
  Minimize2,
  RotateCcw,
  ZoomIn,
  ZoomOut,
  SlidersHorizontal,
} from "lucide-react";
import { SortHeader } from "./sort-header";
import { compareNumeric, type SortState } from "@/lib/sorting";
import { csv, format } from "@/lib/format";
import { chartSvg, pngFromSvg, saveBlob } from "@/lib/chart-export";
import { labels } from "@/lib/screens";
import type { Row } from "@/lib/types";

type ChartProps = {
  showTitle?: boolean;
  rows: Row[];
  series: string[];
  x: string;
  bar?: boolean;
  horizontal?: boolean;
  forecastOrigin?: string;
  maxBarSize?: number;
  yDomain?: [number, number];
  xLabels?: Record<string, string>;
  contextColumns?: string[];
  onPick?: (row: Row) => void;
  pickHint?: string;
  labelOverrides?: Record<string, string>;
  title?: string;
  scope?: string;
};
const palette: Record<string, string> = {
  baseline: "#22d3ee",
  isolation_forest: "#fbbf24",
  autoencoder: "#c4b5fd",
  seed_primary: "#c4b5fd",
  seed_secondary: "#34d399",
  anomaly_revenue: "#fb7185",
  revenue_actual: "#22d3ee",
  revenue_forecast: "#fbbf24",
  transactions_actual: "#34d399",
  transactions_forecast: "#c4b5fd",
  transaction_count: "#22d3ee",
  success_count: "#34d399",
  failed_count: "#fb7185",
  amount_total: "#fbbf24",
  revenue: "#22d3ee",
  net_revenue: "#fbbf24",
  txn_count: "#34d399",
  core_amount: "#22d3ee",
  switch_amount: "#fbbf24",
  diff_amount: "#c4b5fd",
  absolute_group_diff: "#fb7185",
};
const fallback = ["#22d3ee", "#fbbf24", "#c4b5fd"];
const dashed = (key: string) =>
  key.endsWith("_forecast") ||
  key === "revenue_baseline" ||
  key === "forecast" ||
  key === "net_revenue" ||
  key === "switch_amount" ||
  key === "failed_count";
export function Chart(props: ChartProps) {
  // A new result/metric starts with the full range; zoom never leaks to another scope.
  return (
    <InteractiveChart
      key={JSON.stringify([props.x, props.series, props.rows, props.scope])}
      {...props}
    />
  );
}
function InteractiveChart({
  rows,
  series,
  x,
  bar = false,
  horizontal = false,
  forecastOrigin,
  maxBarSize,
  yDomain,
  xLabels = {},
  contextColumns = [],
  onPick,
  pickHint = "chọn dòng để lọc",
  labelOverrides = {},
  title = "Biểu đồ MerchantPulse",
  scope = "",
  showTitle = false,
}: ChartProps) {
  const [tableSort, setTableSort] = useState<SortState>();
  const [range, setRange] = useState({
    start: 0,
    end: Math.max(0, rows.length - 1),
  });
  const [fitY, setFitY] = useState(false);
  const [customizing, setCustomizing] = useState(false);
  const [expanded, setExpanded] = useState(false);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState("");
  const widget = useRef<HTMLDivElement>(null),
    dialog = useRef<HTMLDialogElement>(null),
    expandButton = useRef<HTMLButtonElement>(null);
  const restoreFocus = useRef(false);
  const titleId = useId();
  useEffect(() => {
    if (expanded) dialog.current?.showModal();
    else if (restoreFocus.current) {
      expandButton.current?.focus();
      restoreFocus.current = false;
    }
  }, [expanded]);
  const visibleRows = rows.slice(range.start, range.end + 1);
  const tableRows =
    tableSort && series.includes(tableSort.column)
      ? [...visibleRows].sort((a, b) =>
          compareNumeric(
            a[tableSort.column],
            b[tableSort.column],
            tableSort.direction,
          ),
        )
      : visibleRows;
  const labelFor = (key: string) => labelOverrides[key] || labels[key] || key;
  const xText = (value: unknown) => {
    const id = String(value ?? "—");
    return xLabels[id] ? `${xLabels[id]} · ${id}` : id;
  };
  const exportKeys = [...new Set([x, ...contextColumns, ...series])];
  const color = (key: string, index: number) =>
    palette[key] || fallback[index % fallback.length];
  const plot = visibleRows.map((r, index) => ({
    ...r,
    __rowIndex: range.start + index,
    ...Object.fromEntries(
      series.map((k) => [
        k,
        r[k] === null || r[k] === undefined ? null : Number(r[k]),
      ]),
    ),
  }));
  const pick = (event: unknown) => {
    const value = (event as { activeTooltipIndex?: number | string | null })
      ?.activeTooltipIndex;
    if (value === null || value === undefined) return;
    const index = Number(value);
    if (Number.isInteger(index) && visibleRows[index])
      onPick?.(visibleRows[index]);
  };
  const zoom = (factor: number) => {
    const count = range.end - range.start + 1;
    const length = Math.max(
      2,
      Math.min(rows.length, Math.round(count * factor)),
    );
    const start = Math.max(
      0,
      Math.min(
        rows.length - length,
        Math.round((range.start + range.end - length + 1) / 2),
      ),
    );
    setRange({ start, end: Math.min(rows.length - 1, start + length - 1) });
  };
  const reset = () => {
    setRange({ start: 0, end: Math.max(0, rows.length - 1) });
    setFitY(false);
  };
  const viewLabel = rows.length
    ? `${range.start + 1}–${range.end + 1} / ${rows.length}`
    : "0 / 0";
  const exportScope = [
    scope,
    `Vùng xem ${viewLabel}`,
    rows.length
      ? `${labelFor(x)}: ${rows[range.start]?.[x]} → ${rows[range.end]?.[x]}`
      : "",
    `Trục Y: ${fitY ? "tự động" : "gồm mốc 0"}`,
  ]
    .filter(Boolean)
    .join(" · ");
  const download = async (kind: "png" | "svg" | "csv") => {
    setError("");
    setSaving(true);
    try {
      const name =
        "merchantpulse-" +
        title
          .normalize("NFD")
          .replace(/[\u0300-\u036f]/g, "")
          .replace(/đ/gi, "d")
          .toLowerCase()
          .replace(/[^a-z0-9]+/g, "-")
          .replace(/^-|-$/g, "");
      if (kind === "csv")
        saveBlob(
          new Blob(
            [
              csv(
                visibleRows.map((row) =>
                  Object.fromEntries(exportKeys.map((key) => [key, row[key]])),
                ),
              ),
            ],
            { type: "text/csv;charset=utf-8" },
          ),
          name + ".csv",
        );
      else {
        const svg = widget.current?.querySelector<SVGSVGElement>(
          ".recharts-wrapper > svg.recharts-surface",
        );
        if (!svg) throw new Error("Biểu đồ chưa sẵn sàng.");
        const source = chartSvg(
          svg,
          title,
          exportScope,
          series.map((key, index) => ({
            label: labelFor(key),
            color: color(key, index),
            dashed: !bar && dashed(key),
          })),
        );
        saveBlob(
          kind === "svg"
            ? new Blob([source], { type: "image/svg+xml;charset=utf-8" })
            : await pngFromSvg(source),
          name + "." + kind,
        );
      }
    } catch {
      setError("Không thể tải biểu đồ. Vui lòng thử lại.");
    } finally {
      setSaving(false);
    }
  };
  const common = {
    data: plot,
    onClick: pick,
    margin: { top: 14, right: 20, left: 0, bottom: 12 },
  };
  const axisUnit = series.every((k) => /revenue|amount|diff/.test(k))
    ? "VND"
    : series.some((k) => /rate|growth/.test(k))
      ? "%"
      : series.some((k) => /seed/.test(k))
        ? "MSE"
        : "Giá trị";
  const axisNumber = (value: number) => {
    if (series.some((k) => /rate|growth/.test(k)))
      return `${new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 1 }).format(value * 100)}%`;
    const scale =
      Math.abs(value) >= 1e9
        ? 1e9
        : Math.abs(value) >= 1e6
          ? 1e6
          : Math.abs(value) >= 1e3
            ? 1e3
            : 1;
    return (
      new Intl.NumberFormat("vi-VN", {
        maximumFractionDigits: scale === 1 ? 3 : 1,
      }).format(value / scale) +
      ({ 1000000000: " tỷ", 1000000: " triệu", 1000: " nghìn", 1: "" }[scale] ||
        "")
    );
  };
  const content = (
    <>
      <CartesianGrid stroke="#273247" strokeDasharray="3 5" vertical={false} />
      {horizontal && series.some((k) => /growth/.test(k)) && (
        <ReferenceLine x={0} stroke="#b5c8df" />
      )}
      {forecastOrigin && (
        <ReferenceLine
          x={forecastOrigin}
          stroke="#b998ff"
          label="Bắt đầu dự báo"
        />
      )}
      <XAxis
        type={horizontal ? "number" : "category"}
        dataKey={horizontal ? undefined : x}
        stroke="#95a5ba"
        fontSize={11}
        tickLine={false}
        axisLine={false}
        minTickGap={22}
        tickFormatter={(value) => {
          if (horizontal) return axisNumber(Number(value));
          if (!xLabels[String(value)]) return String(value);
          const text = xLabels[String(value)];
          return text.length > 24 ? text.slice(0, 23) + "…" : text;
        }}
      />
      <YAxis
        type={horizontal ? "category" : "number"}
        dataKey={horizontal ? x : undefined}
        stroke="#95a5ba"
        fontSize={11}
        tickLine={false}
        axisLine={false}
        width={horizontal ? 145 : 70}
        interval={horizontal ? 0 : "preserveEnd"}
        label={
          horizontal
            ? undefined
            : {
                value: axisUnit,
                position: "insideLeft",
                angle: -90,
                offset: 12,
                fill: "#95a5ba",
                fontSize: 10,
              }
        }
        domain={
          horizontal
            ? undefined
            : fitY
              ? ["auto", "auto"]
              : yDomain || [
                  (minimum: number) => Math.min(0, minimum),
                  (maximum: number) => Math.max(0, maximum),
                ]
        }
        tickFormatter={(v) => {
          if (!horizontal) return axisNumber(Number(v));
          const name = String(v);
          return name.length > 21 ? name.slice(0, 20) + "…" : name;
        }}
      />
      <Tooltip
        content={({ active, payload, label }) => {
          if (!active || !payload?.length) return null;
          const raw = rows[Number(payload[0]?.payload?.__rowIndex)];
          return (
            <div className="chart-tooltip">
              <strong>{xText(label)}</strong>
              {series.map((key, index) => (
                <p key={key} style={{ color: color(key, index) }}>
                  {labelFor(key)}: {format(key, raw?.[key])}
                  {/revenue|amount|ticket|settlement|fee|diff/.test(key)
                    ? " VND"
                    : /count/.test(key)
                      ? " giao dịch"
                      : ""}
                </p>
              ))}
            </div>
          );
        }}
      />
      <Legend formatter={(key) => labelFor(String(key))} />
    </>
  );
  const body = (
    <div className="chart-widget" ref={widget} role="group" aria-label={title}>
      {showTitle && !expanded && (
        <div className="insights-chart-title">
          <h2>{title}</h2>
          {scope && <p>{scope}</p>}
        </div>
      )}
      {expanded && (
        <div className="chart-dialog-heading">
          <h2 id={titleId}>{title}</h2>
          <p>{scope}</p>
        </div>
      )}
      <div className="chart-toolbar" aria-label="Công cụ biểu đồ">
        <details className="chart-download">
          <summary>Tải xuống</summary>

          <div className="chart-download-options">
            {(["png", "svg", "csv"] as const).map((kind) => (
              <button
                type="button"
                key={kind}
                disabled={!rows.length || saving}
                aria-label={`Tải ${kind.toUpperCase()}`}
                onClick={() => download(kind)}
              >
                <Download size={13} />
                {kind.toUpperCase()}
              </button>
            ))}
          </div>
        </details>
        <div className="chart-tool-group">
          <button
            type="button"
            aria-label="Thu phóng vào"
            title="Thu phóng vào vùng dữ liệu"
            disabled={visibleRows.length <= 2}
            onClick={() => zoom(0.5)}
          >
            <ZoomIn size={16} />
          </button>
          <button
            type="button"
            aria-label="Thu phóng ra"
            title="Thu phóng ra"
            disabled={
              !rows.length ||
              (range.start === 0 && range.end === rows.length - 1)
            }
            onClick={() => zoom(2)}
          >
            <ZoomOut size={16} />
          </button>
          <button
            type="button"
            onClick={reset}
            aria-label="Khôi phục vùng xem"
            title="Khôi phục vùng xem"
          >
            <RotateCcw size={14} />
          </button>
        </div>
        <button
          type="button"
          aria-label="Tùy chỉnh biểu đồ"
          title="Tùy chỉnh biểu đồ"
          aria-expanded={customizing}
          onClick={() => setCustomizing((value) => !value)}
        >
          <SlidersHorizontal size={15} />
          <span className="chart-tool-label">Tùy chỉnh</span>
        </button>
        <label className="chart-axis" hidden={!customizing}>
          Trục Y
          <select
            aria-label="Thang trục Y"
            value={fitY ? "auto" : "zero"}
            onChange={(e) => setFitY(e.target.value === "auto")}
          >
            <option value="zero">Gồm mốc 0</option>
            <option value="auto">Tự động theo dữ liệu</option>
          </select>
        </label>
        <button
          type="button"
          ref={expanded ? undefined : expandButton}
          aria-label={expanded ? "Thu nhỏ biểu đồ" : "Phóng to biểu đồ"}
          title={expanded ? "Thu nhỏ biểu đồ" : "Phóng to biểu đồ"}
          onClick={() => {
            if (expanded) dialog.current?.close();
            else {
              restoreFocus.current = true;
              setExpanded(true);
            }
          }}
        >
          {expanded ? <Minimize2 size={15} /> : <Maximize2 size={15} />}{" "}
          <span className="chart-tool-label">
            {expanded ? "Thu nhỏ" : "Phóng to"}
          </span>
        </button>
      </div>
      {error && (
        <p className="feedback error" role="alert">
          {error}
        </p>
      )}
      {!rows.length && (
        <p className="empty" role="status">
          Không có dữ liệu biểu đồ trong phạm vi này.
        </p>
      )}
      <div
        className="chart"
        style={
          horizontal ? { minHeight: 72 + visibleRows.length * 27 } : undefined
        }
      >
        <ResponsiveContainer width="100%" height="100%">
          {bar ? (
            <BarChart
              {...common}
              layout={horizontal ? "vertical" : "horizontal"}
            >
              {content}
              {series.map((key, index) => (
                <Bar
                  key={key}
                  dataKey={key}
                  fill={color(key, index)}
                  radius={[5, 5, 0, 0]}
                  maxBarSize={maxBarSize}
                  isAnimationActive={false}
                />
              ))}
            </BarChart>
          ) : (
            <LineChart {...common}>
              {content}
              {series.map((key, index) => (
                <Line
                  key={key}
                  className={`chart-series-${key}`}
                  type="linear"
                  dataKey={key}
                  stroke={
                    key === "anomaly_revenue" ? "none" : color(key, index)
                  }
                  strokeWidth={2.5}
                  strokeDasharray={dashed(key) ? "6 4" : undefined}
                  legendType={dashed(key) ? "diamond" : "circle"}
                  dot={
                    key === "anomaly_revenue"
                      ? {
                          r: 4,
                          fill: "#fb7185",
                          stroke: "#101a2b",
                          strokeWidth: 2,
                        }
                      : visibleRows.length === 1
                        ? { r: 3 }
                        : false
                  }
                  activeDot={{ r: 5 }}
                  connectNulls={false}
                  isAnimationActive={false}
                />
              ))}
            </LineChart>
          )}
        </ResponsiveContainer>
      </div>
      <div className="chart-window" hidden={!customizing}>
        <span className="chart-window-label">Đang xem {viewLabel}</span>
        {rows.length > 1 && (
          <>
            <label>
              Từ điểm
              <input
                type="range"
                aria-label="Điểm bắt đầu"
                min={0}
                max={rows.length - 1}
                value={range.start}
                onChange={(e) =>
                  setRange((r) => ({
                    ...r,
                    start: Math.min(Number(e.target.value), r.end),
                  }))
                }
              />
              <span>{String(rows[range.start]?.[x] ?? "—")}</span>
            </label>
            <label>
              Đến điểm
              <input
                type="range"
                aria-label="Điểm kết thúc"
                min={0}
                max={rows.length - 1}
                value={range.end}
                onChange={(e) =>
                  setRange((r) => ({
                    ...r,
                    end: Math.max(Number(e.target.value), r.start),
                  }))
                }
              />
              <span>{String(rows[range.end]?.[x] ?? "—")}</span>
            </label>
          </>
        )}
      </div>
      <details className="chart-data">
        <summary>
          Dữ liệu biểu đồ · vùng đang xem{onPick ? ` · ${pickHint}` : ""}
        </summary>
        <div className="table-scroll">
          <table>
            <thead>
              <tr>
                <th>{labelFor(x)}</th>
                {contextColumns.map((key) => (
                  <th key={key}>{labelFor(key)}</th>
                ))}
                {series.map((key) => (
                  <SortHeader
                    key={key}
                    column={key}
                    label={labelFor(key)}
                    state={tableSort}
                    onSort={(column, direction) =>
                      setTableSort({ column, direction })
                    }
                  />
                ))}
              </tr>
            </thead>
            <tbody>
              {tableRows.map((row, index) => (
                <tr key={index}>
                  <td>
                    {onPick ? (
                      <button
                        className="text-button"
                        onClick={() => onPick(row)}
                      >
                        {String(row[x] ?? "—")}
                      </button>
                    ) : (
                      String(row[x] ?? "—")
                    )}
                  </td>
                  {contextColumns.map((key) => (
                    <td key={key}>{format(key, row[key])}</td>
                  ))}
                  {series.map((key) => (
                    <td className="numeric" key={key}>
                      {format(key, row[key])}
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </details>
    </div>
  );
  return expanded ? (
    <dialog
      className="chart-dialog"
      aria-labelledby={titleId}
      ref={dialog}
      onClose={() => setExpanded(false)}
      onClick={(e) => {
        if (e.target !== dialog.current) return;
        const box = dialog.current.getBoundingClientRect();
        if (
          e.clientX < box.left ||
          e.clientX > box.right ||
          e.clientY < box.top ||
          e.clientY > box.bottom
        )
          dialog.current.close();
      }}
    >
      {body}
    </dialog>
  ) : (
    body
  );
}
