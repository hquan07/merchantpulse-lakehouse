import type { Row, Value } from "./types";
// Múi giờ nghiệp vụ, trùng BIZ_TZ trong code_etl/shared/business/definitions.py
export const TIME_ZONE = "Asia/Ho_Chi_Minh";
export const isMoney = (key: string) =>
  /revenue|amount|ticket|settlement|fee|diff/.test(key);
// Decimal strings never pass through binary floating point for KPI/table/CSV.
export function decimal(value: string, maximumFractionDigits?: number): string {
  const match = /^(-?)(\d+)(?:\.(\d+))?$/.exec(value);
  if (!match) return value;
  let [, sign, whole, fraction = ""] = match;
  if (
    maximumFractionDigits !== undefined &&
    fraction.length > maximumFractionDigits
  ) {
    const kept = fraction.slice(0, maximumFractionDigits);
    let magnitude = BigInt(whole + kept);
    if (fraction[maximumFractionDigits] >= "5") magnitude += 1n;
    const digits = magnitude
      .toString()
      .padStart(maximumFractionDigits + 1, "0");
    whole = maximumFractionDigits
      ? digits.slice(0, -maximumFractionDigits)
      : digits;
    fraction = maximumFractionDigits
      ? digits.slice(-maximumFractionDigits)
      : "";
    if (magnitude === 0n) sign = "";
  }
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
  if (key === "avg_ticket" || key === "avg_ticket_30d")
    return decimal(String(value), 2);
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

export function localTimestamp(value?: string | null) {
  if (!value) return "—";
  const date = new Date(value);
  return Number.isFinite(date.getTime())
    ? new Intl.DateTimeFormat("vi-VN", {
        dateStyle: "short",
        timeStyle: "medium",
        timeZone: TIME_ZONE,
      }).format(date)
    : value;
}

export function clockTime(value: string) {
  return new Intl.DateTimeFormat("vi-VN", {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    timeZone: TIME_ZONE,
  }).format(new Date(value));
}
