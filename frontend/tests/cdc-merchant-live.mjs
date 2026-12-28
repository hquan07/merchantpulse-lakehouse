// Real isolated CDC merchant diversity, exact export values, filters and bar sizing.
import { expect } from "@playwright/test";
import { launch } from "./live-browser.mjs";
import assert from "node:assert/strict";
import { mkdir, readFile, writeFile } from "node:fs/promises";

const origin = process.env.P10_ORIGIN || "http://127.0.0.1:28092";
const out = process.env.P10_EVIDENCE;
if (!out) throw new Error("P10_EVIDENCE required");
await mkdir(out, { recursive: true });
const browser = await launch({ headless: true });
try {
  const page = await browser.newPage({
    viewport: { width: 1440, height: 1100 },
  });
  const errors = [],
    requests = [];
  page.on("pageerror", (error) => errors.push(error.message));
  page.on("request", (request) => {
    if (request.url().includes("/api/")) requests.push(request.url());
  });
  const ready = page.waitForResponse(
    async (reply) => {
      if (!reply.url().includes("/api/dashboard/realtime/analytics?"))
        return false;
      const body = await reply.json();
      return body.status === "fresh" && body.merchants.length === 5;
    },
    { timeout: 240000 },
  );
  await page.goto(
    origin + "/merchants?source=cdc&window_minutes=15&live_refresh=1",
  );
  const body = await (await ready).json();
  await expect(page.getByText(/5 merchant trong phạm vi CDC/)).toBeVisible();
  await page
    .getByRole("button", { name: "Tạm dừng làm mới CDC", exact: true })
    .click();
  const chart = page.getByRole("group", {
    name: "Merchant theo doanh thu CDC",
    exact: true,
  });
  await chart.locator(".recharts-wrapper > svg.recharts-surface").waitFor();
  const widths = await chart
    .locator(".recharts-bar-rectangle path")
    .evaluateAll((paths) => paths.map((path) => path.getBBox().width));
  assert(
    widths.length > 0 && widths.every((width) => width <= 65),
    JSON.stringify(widths),
  );
  await expect(page.locator(".cdc-analysis-table tbody tr")).toHaveCount(5);
  // Table sorting must not change the revenue ranking or chart export order.
  await page
    .getByRole("combobox", { name: "Sắp xếp CDC" })
    .selectOption("failed_txn_count");
  const download = page.waitForEvent("download");
  await chart.locator(".chart-download summary").click();
  await chart.getByRole("button", { name: "Tải CSV", exact: true }).click();
  const data = await (await download).path();
  const csv = await readFile(data, "utf8");
  for (const row of body.merchants) {
    assert(csv.includes(`"${row.merchant_id}"`));
    assert(csv.includes(`"${row.revenue}"`));
  }
  const order = body.merchants.map((row) => row.merchant_id);
  assert(
    order.every(
      (id, index) =>
        index === 0 || csv.indexOf(id) > csv.indexOf(order[index - 1]),
    ),
  );
  await page.screenshot({ path: out + "/merchant-five.png", fullPage: true });
  const id = "P10_MERCHANT_02";
  const filtered = page.waitForResponse((reply) =>
    reply.url().includes("merchant_id=" + id),
  );
  await page
    .getByRole("combobox", { name: "Merchant CDC", exact: true })
    .selectOption(id);
  const scoped = await (await filtered).json();
  assert.equal(scoped.summary.merchants, 1);
  assert.equal(scoped.merchants[0].merchant_id, id);
  await expect(page.getByText(/1 merchant trong phạm vi CDC/)).toBeVisible();
  await expect(page.locator(".cdc-analysis-table tbody tr")).toHaveCount(1);
  const singleWidths = await chart
    .locator(".recharts-bar-rectangle path")
    .evaluateAll((paths) => paths.map((path) => path.getBBox().width));
  assert(
    singleWidths.every((width) => width <= 65),
    JSON.stringify(singleWidths),
  );
  await page.screenshot({
    path: out + "/merchant-one-filtered.png",
    fullPage: true,
  });
  await page.setViewportSize({ width: 390, height: 844 });
  assert(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  );
  await page.screenshot({ path: out + "/merchant-mobile.png", fullPage: true });
  assert.deepEqual(errors, []);
  assert(requests.every((url) => new URL(url).origin === origin));
  await writeFile(
    out + "/merchant-browser.json",
    JSON.stringify(
      {
        passed: true,
        window_end: body.window_end,
        merchants: body.merchants,
        bar_widths: widths,
        filtered_merchant: id,
        filtered_bar_widths: singleWidths,
        exact_revenue_csv: true,
        source_filter: true,
        chart_rank_independent_of_table_sort: true,
        same_origin: true,
        mobile_overflow: false,
        page_errors: errors,
      },
      null,
      2,
    ) + "\n",
  );
  console.log(
    "PASS real5-merchant CDC chart/table/CSV/filter and bounded single bar; mobile/same-origin",
  );
} finally {
  await browser.close();
}
