import type { Row, Value } from "./types";
export const isMoney = (key: string) =>
  /revenue|amount|ticket|settlement|fee|diff/.test(key);
// Decimal strings never pass through binary floating point for KPI/table/CSV.
export function decimal(value: string): string {
  const match = /^(-?)(\d+)(?:\.(\d+))?$/.exec(value);
  if (!match) return value;
  const [, sign, whole, fraction = ""] = match;
  const tail = fraction.replace(/0+$/, "");
  return (
    sign + BigInt(whole).toLocaleString("vi-VN") + (tail ? "," + tail : "")
  );
}
export function format(key: string, value: Value | undefined): string {
  if (value === null || value === undefined) return "—";
  if (typeof value === "boolean") return value ? "Có" : "Không";
  if (/rate|growth_pct|growth_15d|growth_mtd|percentile/.test(key))
    return (
      (key.startsWith("growth") && Number(value) > 0 ? "+" : "") +
      new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 2 }).format(
        Number(value) * 100,
      ) +
      "%"
    );
  if (key === "rank_change")
    return (Number(value) > 0 ? "+" : "") + decimal(String(value));
  if (isMoney(key) || typeof value === "number") return decimal(String(value));
  return String(value);
}
export function csv(rows: Row[]): string {
  if (!rows.length) return "";
  const keys = Object.keys(rows[0]);
  const quote = (value: Value | undefined) => {
    let text = String(value ?? "");
    if (typeof value !== "number" && /^[\s]*[=+@-]/.test(text))
      text = "'" + text;
    return '"' + text.replace(/"/g, '""') + '"';
  };
  return (
    "\uFEFF" +
    [keys, ...rows.map((row) => keys.map((key) => row[key]))]
      .map((row) => row.map(quote).join(","))
      .join("\r\n")
  );
}
