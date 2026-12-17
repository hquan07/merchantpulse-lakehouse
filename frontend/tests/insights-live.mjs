import { chromium } from "@playwright/test";
import fs from "node:fs";
const browser = await chromium.launch({ headless: true });
try {
  const page = await browser.newPage({
    viewport: { width: 1440, height: 1000 },
  });
  const errors = [];
  page.on("pageerror", (e) => errors.push(e.message));
  await page.goto(
    `${process.env.INSIGHTS_BASE_URL || "http://127.0.0.1:8097"}/insights`,
  );
  await page
    .getByRole("heading", { name: "Cảnh báo & phân nhóm merchant" })
    .waitFor();
  await page.getByRole("table").waitFor();
  await page.screenshot({ path: "/tmp/insights-desktop.png", fullPage: true });
  await page.getByLabel("Mức cảnh báo", { exact: true }).selectOption("high");
  await Promise.all([
    page.waitForResponse(
      (r) => r.url().includes("/api/insights/alerts?") && r.status() === 200,
    ),
    page.getByRole("button", { name: "Áp dụng bộ lọc" }).click(),
  ]);
  await page.getByRole("table").waitFor();
  if (
    await page
      .locator("tbody .insights-severity")
      .filter({ hasText: "Trung bình" })
      .count()
  )
    throw Error("Severity filter failed");
  await page.getByLabel("Mức cảnh báo", { exact: true }).selectOption("");
  await Promise.all([
    page.waitForResponse(
      (r) => r.url().includes("/api/insights/alerts?") && r.status() === 200,
    ),
    page.getByRole("button", { name: "Áp dụng bộ lọc" }).click(),
  ]);
  await page.getByRole("table").waitFor();
  const desktopRows = await page.locator(".insights-results tbody tr").count();
  await Promise.all([
    page.waitForResponse(
      (r) => r.url().includes("/api/insights/segments?") && r.status() === 200,
    ),
    page.getByRole("link", { name: "Phân nhóm", exact: true }).click(),
  ]);
  await page.getByText("Quy mô nhóm tại snapshot").waitFor();
  await page.getByRole("table").waitFor();
  await page.screenshot({ path: "/tmp/insights-segments.png", fullPage: true });
  await page.locator(".insights-results tbody tr a").first().click();
  await page
    .getByRole("heading", { name: "Insight merchant", exact: true })
    .waitFor();
  await page
    .getByLabel("Merchant insights")
    .getByText("Đang tải insight…")
    .waitFor({ state: "hidden" });
  await page.screenshot({ path: "/tmp/insights-merchant.png", fullPage: true });
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto(
    `${process.env.INSIGHTS_BASE_URL || "http://127.0.0.1:8097"}/insights`,
  );
  await page.getByRole("table").waitFor();
  await page.screenshot({ path: "/tmp/insights-mobile.png", fullPage: true });
  const overflow = await page.evaluate(
    () => document.documentElement.scrollWidth > window.innerWidth,
  );
  if (errors.length || overflow || desktopRows !== 50)
    throw Error(JSON.stringify({ errors, overflow, desktopRows }));
  fs.writeFileSync(
    "../tools/insights/evidence/i4-browser.json",
    JSON.stringify(
      {
        desktopRows,
        mobileOverflow: overflow,
        errors,
        merchantDrilldown: true,
      },
      null,
      2,
    ) + "\n",
  );
} finally {
  await browser.close();
}
