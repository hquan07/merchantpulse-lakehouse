import { describe, it, expect } from "vitest";
import { csv, format } from "../src/lib/format";
import { normalize, navigationQuery } from "../src/lib/filters";
import type { Metadata } from "../src/lib/types";
const meta: Metadata = {
  periods: [
    { period_type: "M", period_start: "2026-11-01", period_end: "2026-11-30" },
  ],
  mcc: [],
  provinces: [],
  areas: [],
  statuses: [],
  freshness: [],
};
describe("business display contracts", () => {
  it("preserves large decimal money and null meaning", () => {
    expect(format("revenue", "9007199254740993.25")).toBe(
      "9.007.199.254.740.993,25",
    );
    expect(format("revenue", null)).toBe("—");
    expect(format("growth_pct", 0.15)).toBe("+15%");
    expect(format("rank_change", 3)).toBe("+3");
  });
  it("exports raw precision, quotes and formula protection", () => {
    const result = csv([
      {
        merchant_name: ' =HYPERLINK("x")',
        revenue: "9007199254740993.25",
        missing: null,
      },
    ]);
    expect(result).toContain('"\' =HYPERLINK(""x"")"');
    expect(result).toContain('"9007199254740993.25"');
    expect(result).toContain("\r\n");
  });
  it("drops unsupported route context and resets pagination", () => {
    const result = new URLSearchParams(
      navigationQuery(
        "pos",
        new URLSearchParams(
          "store_id=S1&mcc_code=5812&merchant_id=M1&page=4&sort=revenue",
        ),
      ),
    );
    expect(result.get("merchant_id")).toBe("M1");
    expect(result.get("page")).toBe("1");
    expect(result.has("store_id")).toBe(false);
    expect(result.has("sort")).toBe(false);
  });
  it("only selects published periods and explains fallback", () => {
    const result = normalize(
      "sales",
      new URLSearchParams("start=2026-11-03&end=2026-11-04&page=4"),
      meta,
    );
    expect(result.filters.start).toBe("2026-11-01");
    expect(result.filters.page).toBe("1");
    expect(result.notice).toContain("Gold");
  });
});

it("rounds ticket display to two decimals without altering raw money or CSV", () => {
  expect(format("avg_ticket", "369893.224994")).toBe("369.893,22");
  expect(format("avg_ticket_30d", "12345.235")).toBe("12.345,24");
  expect(format("avg_ticket", "999.995")).toBe("1.000");
  expect(format("avg_ticket", "-1.235")).toBe("-1,24");
  expect(format("avg_ticket", "-0.004")).toBe("0");
  expect(format("avg_ticket", null)).toBe("—");
  expect(format("avg_ticket", "9007199254740993.995")).toBe(
    "9.007.199.254.740.994",
  );
  expect(format("revenue", "369893.224994")).toBe("369.893,224994");
  expect(csv([{ avg_ticket: "369893.224994" }])).toContain('"369893.224994"');
});

it("keeps CDC source across its analytic tabs and clears CDC identities for batch-only tabs", () => {
  const current = new URLSearchParams(
    "source=cdc&window_minutes=5&merchant_id=P8_MERCHANT&store_id=P8_STORE&live_refresh=1",
  );
  const sales = new URLSearchParams(navigationQuery("sales", current));
  expect(sales.get("source")).toBe("cdc");
  expect(sales.get("window_minutes")).toBe("5");
  expect(sales.get("live_refresh")).toBe("1");
  const merchant = new URLSearchParams(navigationQuery("merchant", current));
  expect(merchant.has("store_id")).toBe(false);
  const pos = new URLSearchParams(navigationQuery("pos", current));
  expect(pos.has("source")).toBe(false);
  expect(pos.has("merchant_id")).toBe(false);
});
