// Run against a retained synthetic 61-day batch and the separate P10 projection.
import assert from "node:assert/strict";
import { mkdir, writeFile } from "node:fs/promises";
import { chromium } from "@playwright/test";

const origin = "http://127.0.0.1:28092";
const out = process.env.P10_EVIDENCE;
assert(out, "Set P10_EVIDENCE to a new local evidence directory");
await mkdir(out, { recursive: true });
const browser = await chromium.launch();
try {
  const page = await browser.newPage({
    viewport: { width: 1440, height: 960 },
  });
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  page.on("response", (response) => {
    if (response.status() >= 400) errors.push(response.url());
  });
  const read = async (path) => {
    const response = await page.request.get(origin + path);
    assert.equal(response.status(), 200, path);
    return response.json();
  };
  const windows = [];
  for (const minutes of [5, 15, 60]) {
    const base = "/api/dashboard/realtime";
    const query = "?window_minutes=" + minutes;
    const raw = await read(base + query);
    const analytics = await read(base + "/analytics" + query);
    assert(["fresh", "stale"].includes(raw.status));
    assert.equal(raw.status, analytics.status);
    assert(raw.projection_updated_at && raw.source_watermark_at);
    assert.equal(raw.projection_updated_at, analytics.projection_updated_at);
    assert.equal(raw.source_watermark_at, analytics.source_watermark_at);
    assert.equal(
      raw.data.transaction_count,
      raw.data.success_count + raw.data.failed_count,
    );
    assert.equal(raw.data.success_count, analytics.summary.txn_count);
    assert.equal(raw.data.failed_count, analytics.summary.failed_txn_count);
    assert.equal(raw.data.amount_total, analytics.summary.payment_amount);
    assert.equal(raw.series.length, minutes);
    windows.push({
      minutes,
      status: raw.status,
      ...raw.data,
      published: raw.projection_updated_at,
    });
  }
  assert.equal(new Set(windows.map((row) => row.published)).size, 1);
  const routes = {
    overview: "/overview",
    sales: "/sales",
    merchant: "/merchants/M000001",
    regions: "/regions",
    pos: "/pos-reconciliation",
    cdc: "/overview?source=cdc&window_minutes=15",
    insights: "/insights?view=alerts",
  };
  for (const [name, path] of Object.entries(routes)) {
    await page.goto(origin + path);
    await page
      .locator(name === "insights" ? ".insights-signal" : ".metric-card")
      .first()
      .waitFor();
    await page.waitForLoadState("networkidle");
    for (const width of [1440, 390]) {
      await page.setViewportSize({ width, height: width === 390 ? 844 : 960 });
      await page.evaluate(() => document.fonts.ready);
      await page.screenshot({
        path: out + "/" + name + "-" + width + ".png",
        animations: "disabled",
      });
      assert(
        await page.evaluate(
          () => document.documentElement.scrollWidth <= innerWidth,
        ),
        name + " overflow",
      );
    }
    await page.setViewportSize({ width: 1440, height: 960 });
  }
  assert.deepEqual(errors, []);
  await writeFile(
    out + "/screens.json",
    JSON.stringify({ windows, routes, errors }, null, 2) + "\n",
  );
} finally {
  await browser.close();
}
