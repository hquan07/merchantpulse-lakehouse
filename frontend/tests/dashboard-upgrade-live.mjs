import { chromium } from "@playwright/test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
const origin = process.env.INSIGHTS_BASE_URL || "http://127.0.0.1:8092";
const browser = await chromium.launch({ headless: true });
try {
  const page = await browser.newPage({
    viewport: { width: 1440, height: 1000 },
  });
  page.setDefaultTimeout(60000);
  const errors = [];
  page.on("pageerror", (e) => errors.push(e.message));
  const read = async (path) => {
    const r = await page.request.get(origin + path);
    assert.equal(r.status(), 200);
    return r.json();
  };
  const a = await read("/api/dashboard/merchant?page=1"),
    b = await read("/api/dashboard/merchant?page=2");
  assert.deepEqual(a.chart, b.chart);
  assert.notDeepEqual(a.rows, b.rows);
  const meta = await read("/api/insights/metadata");
  const cohort = await read(`/api/insights/segments-all?run_id=${meta.run_id}`);
  assert.equal(cohort.rows.length, cohort.count);
  assert.ok(cohort.count > 50);
  const heat = await read(`/api/insights/heatmap?run_id=${meta.run_id}`);
  const scores = heat.rows.map(
    (r) => r.series.filter((p) => p.signal_reasons).length,
  );
  assert.deepEqual(
    scores,
    [...scores].sort((a, b) => b - a),
  );
  const overview = await read("/api/dashboard/overview");
  assert.ok(overview.previous.length);
  assert.ok(overview.previous_chart.length);
  await page.goto(origin + "/merchants/M000001");
  const watch = page.getByRole("button", {
    name: /Theo dõi merchant|Đang theo dõi/,
  });
  await watch.waitFor();
  await watch.click();
  await page.reload();
  await page.getByRole("button", { name: "Đang theo dõi ★" }).waitFor();
  const tools = page.locator(".personal-tools");
  await tools.locator("summary").click();
  page.once("dialog", (d) => d.accept("Phạm vi kiểm tra"));
  await tools.getByRole("button", { name: "Lưu bộ lọc hiện tại" }).click();
  await page.reload();
  await page.locator(".personal-tools summary").click();
  await page
    .getByRole("link", { name: "Phạm vi kiểm tra", exact: true })
    .waitFor();
  await page.goto(origin + "/insights?view=alerts");
  await page.locator(".insights-signal").first().click();
  const dialog = page.getByRole("dialog", { name: "Điều tra cảnh báo" });
  await dialog.waitFor();
  await dialog.getByLabel("Người phụ trách").fill("Analyst");
  await dialog.getByLabel("Ghi chú").fill("Cần đối chiếu");
  await dialog.getByRole("button", { name: "Lưu xử lý", exact: true }).click();
  await page.keyboard.press("Escape");
  await page.locator(".insights-signal").first().click();
  assert.equal(
    await dialog.getByLabel("Ghi chú").inputValue(),
    "Cần đối chiếu",
  );
  await page.keyboard.press("Escape");
  await page.goto(origin + "/regions");
  await page
    .getByLabel("Chỉ số biểu đồ", { exact: true })
    .selectOption("growth_pct");
  await page.locator(".recharts-wrapper > svg.recharts-surface").waitFor();
  await page.goto(origin + "/pos-reconciliation");
  await page
    .getByRole("heading", { name: "Diễn biến đối soát theo ngày" })
    .waitFor();
  await page.screenshot({
    path: "/tmp/upgraded-pos-final.png",
    fullPage: true,
  });
  const response = await page.request.get(
    origin + "/api/dashboard/merchant/export?merchant_id=M000001",
  );
  assert.equal(response.status(), 200);
  const csv = await response.text();
  assert.ok(csv.includes("M000001"));
  assert.ok(!csv.includes("M000002"));
  await page.setViewportSize({ width: 390, height: 844 });
  assert.equal(
    await page.evaluate(
      () => document.documentElement.scrollWidth > innerWidth,
    ),
    false,
  );
  await page.screenshot({
    path: "/tmp/upgraded-mobile-final.png",
    fullPage: true,
  });
  assert.deepEqual(errors, []);
  const evidence = {
    passed: true,
    cohort: cohort.count,
    topIndependentOfPagination: true,
    heatmapPriority: true,
    previousPeriod: true,
    watchlistPersists: true,
    savedFiltersPersist: true,
    caseNotesPersist: true,
    exportFilteredScope: true,
    mobileOverflow: false,
    errors,
  };
  await fs.writeFile(
    "/tmp/dashboard-upgrade-evidence.json",
    JSON.stringify(evidence, null, 2),
  );
  console.log(JSON.stringify(evidence, null, 2));
} finally {
  await browser.close();
}
