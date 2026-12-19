// Actual source selection on existing overview/sales/merchant screens.
import { chromium } from "@playwright/test";
import { mkdir, writeFile } from "node:fs/promises";
const origin = "http://127.0.0.1:28092";
const out = process.env.P10_EVIDENCE;
if (!out) throw new Error("P10_EVIDENCE required");
await mkdir(out, { recursive: true });
const browser = await chromium.launch({ headless: true });
try {
  const page = await browser.newPage({
    viewport: { width: 1440, height: 1000 },
  });
  page.setDefaultTimeout(90000);
  const requests = [],
    errors = [],
    views = [];
  page.on("request", (r) => requests.push(r.url()));
  page.on("pageerror", (e) => errors.push(e.message));
  await page.goto(origin + "/overview");
  await page
    .getByRole("button", { name: "CSV trang này", exact: true })
    .waitFor();
  const initial = page.waitForResponse((r) =>
    r.url().includes("/api/dashboard/realtime/analytics?"),
  );
  await page
    .getByRole("combobox", { name: "Nguồn phân tích" })
    .selectOption("cdc");
  const first = await (await initial).json();
  if (!first.summary) throw new Error(JSON.stringify(first));
  await page
    .getByRole("group", { name: "Diễn biến doanh thu CDC", exact: true })
    .locator(".recharts-wrapper > svg.recharts-surface")
    .waitFor();
  if (!page.url().includes("source=cdc"))
    throw new Error("Missing source selection");
  await page.screenshot({ path: out + "/overview-cdc.png", fullPage: true });
  views.push({ tab: "overview", summary: first.summary });
  const navigation = page.getByRole("navigation", { name: "Điều hướng chính" });
  await navigation
    .getByRole("link", { name: "Doanh thu", exact: true })
    .click();
  await page
    .getByRole("heading", { name: "Phân tích doanh thu", exact: true })
    .waitFor();
  await page
    .getByRole("group", { name: "Diễn biến doanh thu CDC", exact: true })
    .locator(".recharts-wrapper > svg.recharts-surface")
    .waitFor();
  if (
    (await page
      .getByRole("combobox", { name: "Nguồn phân tích" })
      .inputValue()) !== "cdc"
  )
    throw new Error("Lost CDC mode");
  const filter = page.waitForResponse(
    (r) =>
      r.url().includes("/api/dashboard/realtime/analytics?") &&
      r.url().includes("store_id=P8_STORE"),
  );
  await page
    .getByRole("combobox", { name: "Cửa hàng CDC" })
    .selectOption("P8_STORE");
  const filtered = await (await filter).json();
  if (filtered.stores.some((r) => r.store_id !== "P8_STORE"))
    throw new Error("Store scope mismatch");
  await page.screenshot({ path: out + "/sales-cdc.png", fullPage: true });
  views.push({ tab: "sales", summary: filtered.summary });
  await navigation.getByRole("link", { name: "Merchant", exact: true }).click();
  const merchants = page.getByRole("group", {
    name: "Merchant theo doanh thu CDC",
    exact: true,
  });
  await merchants.locator(".recharts-wrapper > svg.recharts-surface").waitFor();
  if (new URL(page.url()).searchParams.has("store_id"))
    throw new Error("Store filter leaked to merchant mode");
  if (await page.locator('.cdc-analysis-table a[href^="/merchants/"]').count())
    throw new Error("CDC linked into batch Merchant360");
  await page.screenshot({ path: out + "/merchants-cdc.png", fullPage: true });
  const pending = page.waitForResponse(
    (r) =>
      r.url().includes("/api/dashboard/realtime/analytics?") &&
      r.url().includes("merchant_id=P8_MERCHANT"),
  );
  await page.getByRole("button", { name: "P8_MERCHANT", exact: true }).click();
  const merchantData = await (await pending).json();
  views.push({ tab: "merchant", summary: merchantData.summary });
  const downloadPromise = page.waitForEvent("download");
  await page
    .getByRole("button", { name: "CSV trang CDC", exact: true })
    .click();
  await (await downloadPromise).saveAs(out + "/merchant-cdc.csv");
  await page.setViewportSize({ width: 390, height: 844 });
  if (
    await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)
  )
    throw new Error("Mobile overflow");
  await page.screenshot({
    path: out + "/merchant-cdc-mobile.png",
    fullPage: true,
  });
  await page.setViewportSize({ width: 1440, height: 1000 });
  await page
    .getByRole("combobox", { name: "Nguồn phân tích" })
    .selectOption("batch");
  await page
    .getByRole("button", { name: "CSV trang này", exact: true })
    .waitFor();
  if (new URL(page.url()).searchParams.has("merchant_id"))
    throw new Error("CDC merchant ID leaked into batch");
  const batch = await (
    await page.request.get(
      origin + "/api/dashboard/overview?start=2026-11-01&end=2026-11-30",
    )
  ).json();
  if (batch.summary[0].revenue !== "165520930000.00")
    throw new Error("Baseline revenue changed");
  if (
    requests.some(
      (url) => url.startsWith("http") && new URL(url).origin !== origin,
    )
  )
    throw new Error("Browser left same origin");
  if (errors.length) throw new Error(errors.join("\n"));
  await writeFile(
    out + "/business-browser.json",
    JSON.stringify(
      {
        passed: true,
        views,
        requests,
        errors,
        batch_revenue: batch.summary[0].revenue,
      },
      null,
      2,
    ),
  );
  console.log(
    "PASS existing overview/sales/merchant CDC source, scoped filters/navigation, CSV/mobile and switch back to Gold",
  );
} finally {
  await browser.close();
}
