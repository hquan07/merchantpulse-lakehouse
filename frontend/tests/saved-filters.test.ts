import { describe, expect, it } from "vitest";
import {
  completeFields,
  deserialize,
  selectedFields,
  serialize,
  validateScope,
} from "@/lib/saved-filters";
import { defaultInsightScope, readInsightScope } from "@/lib/insights-scope";
import { mergeFilters } from "@/lib/filters";
import { zoomRange } from "@/lib/chart-range";
import type { Metadata } from "@/lib/types";

const meta: Metadata = {
  periods: [
    { period_type: "M", period_start: "2026-11-01", period_end: "2026-11-30" },
  ],
  mcc: [{ mcc_code: "5812" }],
  provinces: [{ province_code: "HCM" }],
  areas: [],
  statuses: [],
  freshness: [],
};
const period = { start: "2026-11-01", end: "2026-11-30", period_type: "M" };

describe("saved filters contract", () => {
  it("persists only fields for the current source and route", () => {
    const filters = selectedFields("batch:merchant", {
      ...period,
      merchant_id: "M000001",
      store_id: "X",
      page: "5",
      source: "cdc",
      live_refresh: "1",
      sort: "date",
    });
    expect(filters).toEqual({ ...period, merchant_id: "M000001" });
    const items = [{ id: "a", name: "Merchant", filters }];
    expect(deserialize("batch:merchant", serialize(items))).toEqual(items);
    expect(completeFields("batch:merchant", filters).mcc_code).toBe("");
  });
  it("detects expired periods and options without silently switching selection", () => {
    expect(
      validateScope("batch:sales", { ...period, province_code: "HCM" }, meta),
    ).toBeUndefined();
    expect(
      validateScope("batch:sales", { ...period, province_code: "GONE" }, meta),
    ).toContain("không còn");
    expect(
      validateScope("batch:sales", { ...period, end: "2026-11-29" }, meta),
    ).toContain("Kỳ Gold");
    expect(
      validateScope("batch:overview", { ...period, end: "2026-02-31" }, meta),
    ).toContain("Khoảng ngày");
    expect(validateScope("cdc:sales", { window_minutes: "12" })).toContain(
      "không hợp lệ",
    );
  });
  it("refuses an overlong saved scope instead of silently dropping a filter", () => {
    const filters = { ...period, search: "a".repeat(65) };
    expect(validateScope("batch:overview", filters, meta)).toContain(
      "không hợp lệ",
    );
    expect(
      deserialize(
        "batch:overview",
        serialize([{ id: "long", name: "Long", filters }]),
      ),
    ).toEqual([]);
  });
  it("rejects unsupported storage versions and discards duplicate IDs and unrelated values", () => {
    expect(() =>
      deserialize("cdc:merchant", '{"version":0,"items":[]}'),
    ).toThrow();
    expect(
      deserialize(
        "cdc:merchant",
        JSON.stringify({
          version: 1,
          items: [
            {
              id: "x",
              name: "Saved",
              filters: {
                window_minutes: "15",
                store_id: "X",
                merchant_id: "M",
              },
            },
            { id: "x", name: "Duplicate", filters: {} },
            { id: "y", name: "", filters: {} },
          ],
        }),
      ),
    ).toEqual([
      {
        id: "x",
        name: "Saved",
        filters: { window_minutes: "15", merchant_id: "M" },
      },
    ]);
  });
});

it("reads shared Insights URL and clamps invalid pagination", () => {
  const value = readInsightScope(
    new URLSearchParams("view=segments&merchant_id=M1&page=3&sort=revenue"),
    defaultInsightScope("2026-12-05"),
  );
  expect([value.scope.start, value.scope.end]).toEqual([
    "2026-12-01",
    "2026-12-05",
  ]);
  expect(value.view).toBe("segments");
  expect(value.page).toBe(3);
  expect(value.scope.merchant).toBe("M1");
  expect(
    readInsightScope(
      new URLSearchParams("view=unknown&page=1.5"),
      defaultInsightScope(),
    ).page,
  ).toBe(1);
});

it("resets pagination for scope and sort changes and preserves explicit page navigation", () => {
  const current = {
    ...period,
    page: "4",
    province_code: "HCM",
    sort: "revenue",
  };
  expect(mergeFilters(current, { province_code: "" })).toEqual({
    ...period,
    page: "1",
    sort: "revenue",
  });
  expect(mergeFilters(current, { sort: "name" }).page).toBe("1");
  expect(mergeFilters(current, { page: "5" }).page).toBe("5");
});

it("zooms within the current range without changing the raw rows", () => {
  expect(zoomRange({ start: 0, end: 9 }, 10, 0.5)).toEqual({
    start: 3,
    end: 7,
  });
  expect(zoomRange({ start: 8, end: 9 }, 10, 2)).toEqual({ start: 6, end: 9 });
  expect(zoomRange({ start: 0, end: 0 }, 1, 0.5)).toEqual({ start: 0, end: 0 });
});
