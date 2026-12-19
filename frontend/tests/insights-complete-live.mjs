import { chromium } from "@playwright/test";
import fs from "node:fs";
const origin = process.env.INSIGHTS_BASE_URL || "http://127.0.0.1:8097";
const out = process.env.INSIGHTS_EVIDENCE || "../artifacts/insights-browser";
fs.mkdirSync(out, { recursive: true });
const browser = await chromium.launch({ headless: true });
try {
  const page = await browser.newPage({
    viewport: { width: 1440, height: 1000 },
  });
  const errors = [];
  page.on("pageerror", (e) => errors.push(e.message));
  await page.goto(origin + "/insights");
  await page.getByRole("table").first().waitFor({ timeout: 60000 });
  const merchantId = (
    await page.locator(".insights-results tbody a").first().innerText()
  ).trim();
  await page.getByText("Bộ lọc nâng cao", { exact: true }).click();
  await page.getByLabel("Mã merchant", { exact: true }).fill(merchantId);
  await Promise.all([
    page.waitForResponse(
      (r) =>
        r.url().includes("/api/insights/alerts?") &&
        r.url().includes("merchant_id="),
    ),
    page.getByRole("button", { name: "Áp dụng bộ lọc" }).click(),
  ]);
  await page.locator(".insights-results tbody a").first().waitFor();
  const merchants = await page
    .locator(".insights-results tbody a")
    .allInnerTexts();
  if (!merchants.length || merchants.some((id) => id.trim() !== merchantId))
    throw Error("Merchant filter failed");
  await page.getByLabel("Mã merchant", { exact: true }).fill("");
  await Promise.all([
    page.waitForResponse(
      (r) =>
        r.url().includes("/api/insights/alerts?") &&
        !r.url().includes("merchant_id="),
    ),
    page.getByRole("button", { name: "Áp dụng bộ lọc" }).click(),
  ]);
  await page.locator(".insights-results tbody a").first().waitFor();
  await page.getByText("Heatmap merchant × ngày", { exact: false }).click();
  await page.locator(".heat-cell").first().waitFor();
  const heatCells = await page.locator(".heat-cell").count();
  if (heatCells > 168 || heatCells === 0) throw Error("Heatmap bounds failed");
  await page.getByRole("link", { name: "Dự báo", exact: true }).click();
  await page
    .getByLabel("Chuỗi dự báo", { exact: true })
    .waitFor({ timeout: 60000 });
  await page
    .getByRole("heading", { name: "Đối chiếu trên holdout 7 ngày" })
    .waitFor();
  const forecastSeries = await page
    .getByLabel("Chuỗi dự báo", { exact: true })
    .locator("option")
    .count();
  await page.screenshot({
    path: out + "/insights-forecast-complete.png",
    fullPage: true,
  });
  await page.getByRole("link", { name: "Phân nhóm", exact: true }).click();
  await page.getByText("Median và IQR theo nhóm", { exact: true }).waitFor();
  await page.getByText("Median và IQR theo nhóm", { exact: true }).click();
  await page
    .getByRole("heading", { name: "Đóng góp doanh thu 30 ngày trước" })
    .waitFor();
  const scatter = page.getByLabel("Doanh thu và tăng trưởng", { exact: true });
  await scatter.getByRole("button", { name: "Phóng to", exact: true }).click();
  const download = page.waitForEvent("download");
  await scatter.getByRole("button", { name: "CSV", exact: true }).click();
  const file = await download;
  if (!file.suggestedFilename().endsWith(".csv"))
    throw Error("Scatter export failed");
  await scatter.getByRole("button", { name: "Đặt lại", exact: true }).click();
  await page.locator(".insights-results tbody a").first().click();
  await page
    .getByRole("heading", { name: "Nhóm hành vi & so sánh peer" })
    .waitFor({ timeout: 60000 });
  await page.screenshot({
    path: out + "/insights-peer-complete.png",
    fullPage: true,
  });
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto(origin + "/insights");
  await page.getByRole("table").first().waitFor({ timeout: 60000 });
  await page.getByRole("link", { name: "Dự báo", exact: true }).click();
  await page
    .getByLabel("Chuỗi dự báo", { exact: true })
    .waitFor({ timeout: 60000 });
  await page.screenshot({
    path: out + "/insights-forecast-mobile.png",
    fullPage: true,
  });
  const overflow = await page.evaluate(
    () => document.documentElement.scrollWidth > innerWidth,
  );
  if (errors.length || overflow)
    throw Error(JSON.stringify({ errors, overflow }));
  fs.writeFileSync(
    out + "/completion-browser.json",
    JSON.stringify(
      {
        heatCells,
        forecastSeries,
        scatterZoomAndCsv: true,
        merchantFilter: true,
        peerComparison: true,
        desktopAndMobile: true,
        overflow,
        errors,
      },
      null,
      2,
    ) + "\n",
  );
} finally {
  await browser.close();
}
