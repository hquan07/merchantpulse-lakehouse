import { fields, screens } from "./screens";
import type { Filters, Metadata, Tab } from "./types";
export function normalize(
  tab: Tab,
  input: URLSearchParams,
  meta: Metadata,
): { filters: Filters; notice: string } {
  const filters: Filters = {};
  for (const key of [
    "start",
    "end",
    "period_type",
    "sort",
    "search",
    "page",
    ...fields[tab],
  ]) {
    const value = input.get(key);
    if (value) filters[key] = value;
  }
  const preferred =
    meta.periods.find((p) => p.period_type === "M") || meta.periods[0];
  filters.start ||= String(preferred?.period_start || "2026-11-01");
  filters.end ||= String(preferred?.period_end || "2026-11-30");
  filters.period_type ||= String(preferred?.period_type || "M");
  filters.page ||= "1";
  filters.sort ||= Object.keys(screens[tab].sort)[0];
  let notice = "";
  if (
    !["overview", "pos"].includes(tab) &&
    !meta.periods.some(
      (p) =>
        p.period_type === filters.period_type &&
        p.period_start === filters.start &&
        p.period_end === filters.end,
    )
  ) {
    if (preferred) {
      filters.start = String(preferred.period_start);
      filters.end = String(preferred.period_end);
      filters.period_type = String(preferred.period_type);
      filters.page = "1";
    }
    notice =
      "Khoảng ngày không khớp kỳ Gold có sẵn. Đã chọn kỳ được công bố; hãy kiểm tra phạm vi báo cáo.";
  }
  if (tab === "region") filters.geo_level ||= "PROVINCE";
  return { filters, notice };
}
export function query(filters: Filters): string {
  return new URLSearchParams(
    Object.entries(filters).filter(([, v]) => v !== ""),
  ).toString();
}
export function navigationQuery(tab: Tab, current: URLSearchParams): string {
  const next = new URLSearchParams();
  if (
    current.get("source") === "cdc" &&
    ["overview", "sales", "merchant"].includes(tab)
  ) {
    for (const key of [
      "source",
      "window_minutes",
      "merchant_id",
      "store_id",
      "live_refresh",
    ]) {
      const value = current.get(key);
      if (value) next.set(key, value);
    }
    if (tab === "merchant") next.delete("store_id");
    return next.toString();
  }
  if (current.get("source") === "cdc") {
    for (const key of ["start", "end", "period_type"]) {
      const value = current.get(key);
      if (value) next.set(key, value);
    }
    next.set("page", "1");
    return next.toString();
  }
  for (const key of ["start", "end", "period_type", "search", ...fields[tab]]) {
    const value = current.get(key);
    if (value) next.set(key, value);
  }
  next.set("page", "1");
  return next.toString();
}

export function mergeFilters(current: Filters, patch: Filters): Filters {
  const next = { ...current, ...patch };
  if (
    !("page" in patch) &&
    Object.keys(patch).some((key) => current[key] !== patch[key])
  )
    next.page = "1";
  return Object.fromEntries(
    Object.entries(next).filter(([, value]) => Boolean(value)),
  );
}
