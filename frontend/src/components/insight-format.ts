import { decimal } from "@/lib/format";
import type { Row } from "@/lib/types";
import type { Insight } from "./insight-types";

const clusterColors = ["#22d3ee", "#fbbf24", "#c4b5fd", "#34d399"];
export const clusterColor = (id = 0) =>
  clusterColors[id % clusterColors.length];

export const displayDate = (value?: string) =>
  value ? value.split("-").reverse().join("/") : "—";

export const number = (value?: number) =>
  value === undefined ? "—" : decimal(String(value));

const share = (value: number) =>
  `${new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 1 }).format(value * 100)}%`;

export const percent = (value?: number | null) =>
  value == null ? "—" : `${value > 0 ? "+" : ""}${share(value)}`;

export function metricValue(row: Insight, value?: string | number) {
  if (value == null) return "—";
  if (
    row.metric?.endsWith("rate") ||
    row.reason?.includes("RATE") ||
    row.reason === "REFUND_SPIKE"
  )
    return share(Number(value));
  const money =
    row.metric === "revenue" ||
    row.metric === "pos_difference" ||
    row.reason?.startsWith("REVENUE");
  return decimal(String(value), 2) + (money ? " ₫" : "");
}

/** CSV holds one value per cell, so nested evidence is left out. */
export const flatRow = (row: Insight) =>
  Object.fromEntries(
    Object.entries(row).filter(([, v]) => v == null || typeof v !== "object"),
  ) as Row;
