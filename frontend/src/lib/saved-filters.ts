import { fields } from "./screens";
import type { Filters, Metadata, Tab } from "./types";

export type FilterScope =
  | `batch:${Tab}`
  | `cdc:${Tab}`
  | `insights:${"alerts" | "segments" | "forecasts" | "evaluation"}`;
export type SavedFilter = { id: string; name: string; filters: Filters };
const VERSION = 1;
const LIMIT = 20;

export function scopeFields(scope: FilterScope): string[] {
  if (scope.startsWith("batch:"))
    return [
      "start",
      "end",
      "period_type",
      "search",
      ...fields[scope.slice(6) as Tab],
    ];
  if (scope.startsWith("cdc:"))
    return [
      "window_minutes",
      "merchant_id",
      ...(scope === "cdc:merchant" ? [] : ["store_id"]),
    ];
  return [
    "start",
    "end",
    "mcc_code",
    ...(scope === "insights:forecasts" ? [] : ["merchant_id"]),
    ...(scope === "insights:alerts" ? ["severity"] : []),
  ];
}

export function selectedFields(scope: FilterScope, values: Filters): Filters {
  return Object.fromEntries(
    scopeFields(scope).flatMap((key) => {
      const value = values[key];
      return typeof value === "string" && value.length <= 64 && value
        ? [[key, value]]
        : [];
    }),
  );
}

function hasInvalidFields(scope: FilterScope, values: Filters) {
  return scopeFields(scope).some((key) => {
    const value = values[key];
    return (
      value !== undefined && (typeof value !== "string" || value.length > 64)
    );
  });
}

export function completeFields(scope: FilterScope, values: Filters): Filters {
  return Object.fromEntries(
    scopeFields(scope).map((key) => [key, values[key] || ""]),
  );
}

export function storageKey(scope: FilterScope): string {
  return `mp-saved-filters-v${VERSION}:${scope}`;
}

export function deserialize(
  scope: FilterScope,
  raw: string | null,
): SavedFilter[] {
  if (!raw) return [];
  const parsed: unknown = JSON.parse(raw);
  if (
    !parsed ||
    typeof parsed !== "object" ||
    !("version" in parsed) ||
    parsed.version !== VERSION ||
    !("items" in parsed) ||
    !Array.isArray(parsed.items)
  )
    throw new Error("Phiên bản bộ lọc đã lưu không hợp lệ.");
  const items: SavedFilter[] = [];
  const ids = new Set<string>();
  for (const item of parsed.items.slice(0, LIMIT)) {
    if (
      !item ||
      typeof item.id !== "string" ||
      item.id.length > 64 ||
      ids.has(item.id) ||
      typeof item.name !== "string" ||
      !item.name.trim() ||
      item.name.length > 48 ||
      !item.filters ||
      typeof item.filters !== "object" ||
      hasInvalidFields(scope, item.filters)
    )
      continue;
    ids.add(item.id);
    items.push({
      id: item.id,
      name: item.name,
      filters: selectedFields(scope, item.filters),
    });
  }
  return items;
}

export function serialize(items: SavedFilter[]) {
  return JSON.stringify({ version: VERSION, items: items.slice(0, LIMIT) });
}

function validDate(value?: string) {
  if (!value || !/^\d{4}-\d{2}-\d{2}$/.test(value)) return false;
  const date = new Date(value);
  return (
    Number.isFinite(date.getTime()) && date.toISOString().slice(0, 10) === value
  );
}
export function validateScope(
  scope: FilterScope,
  values: Filters,
  meta?: Metadata,
): string | undefined {
  if (hasInvalidFields(scope, values))
    return "Giá trị bộ lọc đã lưu không hợp lệ.";
  if (scope.startsWith("cdc:")) {
    return ["5", "15", "60"].includes(values.window_minutes)
      ? undefined
      : "Cửa sổ CDC đã lưu không hợp lệ.";
  }
  if (
    !validDate(values.start) ||
    !validDate(values.end) ||
    values.start > values.end
  )
    return "Khoảng ngày đã lưu không hợp lệ.";
  if (scope.startsWith("insights:")) {
    if (values.severity && !["high", "medium", "low"].includes(values.severity))
      return "Mức cảnh báo đã lưu không hợp lệ.";
    return;
  }
  if (!meta) return "Chưa có danh mục để kiểm tra bộ lọc.";
  if (!["D", "W", "M"].includes(values.period_type))
    return "Loại kỳ đã lưu không hợp lệ.";
  if (
    !["batch:overview", "batch:pos"].includes(scope) &&
    !meta.periods.some(
      (p) =>
        p.period_type === values.period_type &&
        p.period_start === values.start &&
        p.period_end === values.end,
    )
  )
    return "Kỳ Gold đã lưu không còn trong danh mục.";
  const options: [string, string[]][] = [
    ["province_code", meta.provinces.map((r) => String(r.province_code))],
    ["mcc_code", meta.mcc.map((r) => String(r.mcc_code))],
    ["area", meta.areas.map((r) => String(r.area))],
    ["geo_level", ["PROVINCE", "DISTRICT", "BRANCH"]],
    [
      "recon_status",
      ["EXCEPTIONS", ...meta.statuses.map((r) => String(r.recon_status))],
    ],
  ];
  for (const [key, allowed] of options)
    if (values[key] && !allowed.includes(values[key]))
      return "Một giá trị trong bộ lọc đã lưu không còn trong danh mục.";
}
