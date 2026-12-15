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
  BarChart,
  Bar,
} from "recharts";
import { useState } from "react";
import { SortHeader } from "./sort-header";
import { compareNumeric, type SortState } from "@/lib/sorting";
import { format } from "@/lib/format";
import { labels } from "@/lib/screens";
import type { Row } from "@/lib/types";
const colors = ["#22d3ee", "#60a5fa", "#34d399"];
export function Chart({
  rows,
  series,
  x,
  bar = false,
  onPick,
  labelOverrides = {},
}: {
  rows: Row[];
  series: string[];
  x: string;
  bar?: boolean;
  onPick?: (row: Row) => void;
  labelOverrides?: Record<string, string>;
}) {
  const [tableSort, setTableSort] = useState<SortState>();
  const tableRows =
    tableSort && series.includes(tableSort.column)
      ? [...rows].sort((a, b) =>
          compareNumeric(
            a[tableSort.column],
            b[tableSort.column],
            tableSort.direction,
          ),
        )
      : rows;
  const labelFor = (key: string) => labelOverrides[key] || labels[key] || key;
  const plot = rows.map((r, index) => ({
    ...r,
    __rowIndex: index,
    ...Object.fromEntries(
      series.map((k) => [
        k,
        r[k] === null || r[k] === undefined ? null : Number(r[k]),
      ]),
    ),
  }));
  const pick = (event: unknown) => {
    const e = event as { activeTooltipIndex?: number | string };
    const i = Number(e?.activeTooltipIndex);
    if (Number.isInteger(i) && rows[i]) onPick?.(rows[i]);
  };
  const common = {
    data: plot,
    onClick: pick,
    margin: { top: 14, right: 20, left: 0, bottom: 12 },
  };
  const content = (
    <>
      <CartesianGrid stroke="#273247" strokeDasharray="3 5" vertical={false} />
      <XAxis
        dataKey={x}
        stroke="#95a5ba"
        fontSize={11}
        tickLine={false}
        axisLine={false}
        minTickGap={22}
      />
      <YAxis
        stroke="#95a5ba"
        fontSize={11}
        tickLine={false}
        axisLine={false}
        width={60}
        tickFormatter={(v) =>
          new Intl.NumberFormat("vi-VN", { notation: "compact" }).format(v)
        }
      />
      <Tooltip
        content={({ active, payload, label }) => {
          if (!active || !payload?.length) return null;
          const raw = rows[Number(payload[0]?.payload?.__rowIndex)];
          return (
            <div className="chart-tooltip">
              <strong>{String(label)}</strong>
              {series.map((k) => (
                <p key={k}>
                  {labelFor(k)}: {format(k, raw?.[k])}
                </p>
              ))}
            </div>
          );
        }}
      />
      <Legend formatter={(key) => labelFor(String(key))} />
    </>
  );
  return (
    <>
      <div className="chart">
        <ResponsiveContainer width="100%" height="100%">
          {bar ? (
            <BarChart {...common}>
              {content}
              {series.map((k, i) => (
                <Bar
                  key={k}
                  dataKey={k}
                  fill={colors[i % colors.length]}
                  radius={[5, 5, 0, 0]}
                />
              ))}
            </BarChart>
          ) : (
            <LineChart {...common}>
              {content}
              {series.map((k, i) => (
                <Line
                  key={k}
                  type="linear"
                  dataKey={k}
                  stroke={colors[i % colors.length]}
                  strokeWidth={2.5}
                  dot={false}
                  activeDot={{ r: 5 }}
                  connectNulls={false}
                  isAnimationActive={false}
                />
              ))}
            </LineChart>
          )}
        </ResponsiveContainer>
      </div>
      <details className="chart-data">
        <summary>Dữ liệu biểu đồ{onPick ? " · chọn dòng để lọc" : ""}</summary>
        <div className="table-scroll">
          <table>
            <thead>
              <tr>
                <th>{labels[x] || x}</th>
                {series.map((k) => (
                  <SortHeader
                    key={k}
                    column={k}
                    label={labelFor(k)}
                    state={tableSort}
                    onSort={(column, direction) =>
                      setTableSort({ column, direction })
                    }
                  />
                ))}
              </tr>
            </thead>
            <tbody>
              {tableRows.map((r, i) => (
                <tr key={i}>
                  <td>
                    {onPick ? (
                      <button className="text-button" onClick={() => onPick(r)}>
                        {String(r[x] ?? "—")}
                      </button>
                    ) : (
                      String(r[x] ?? "—")
                    )}
                  </td>
                  {series.map((k) => (
                    <td key={k}>{format(k, r[k])}</td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </details>
    </>
  );
}
