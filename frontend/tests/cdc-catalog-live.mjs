// Real source names and IDs through isolated CDC serving, export and batch profile.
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
    viewport: { width: 1600, height: 1100 },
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
      return (
        body.status === "fresh" &&
        body.catalog_status === "available" &&
        body.merchants.filter((row) => row.catalog_source === "baseline_copy")
          .length === 5
      );
    },
    { timeout: 180000 },
  );
  await page.goto(
    origin + "/merchants?source=cdc&window_minutes=15&live_refresh=1",
  );
  const body = await (await ready).json();
  const originals = body.catalog.merchants.filter(
    (row) => row.source_kind === "baseline_copy",
  );
  for (const merchant of originals) {
    await expect(
      page.getByRole("option", {
        name: merchant.merchant_name + " · " + merchant.merchant_id,
        exact: true,
      }),
    ).toBeAttached();
  }
  await page
    .getByRole("button", { name: "Tạm dừng làm mới CDC", exact: true })
    .click();
  const chart = page.getByRole("group", {
    name: "Merchant theo doanh thu CDC",
    exact: true,
  });
  await chart.locator(".recharts-wrapper > svg.recharts-surface").waitFor();
  const download = page.waitForEvent("download");
  await chart.locator(".chart-download summary").click();
  await chart.getByRole("button", { name: "Tải CSV", exact: true }).click();
  const csv = await readFile(await (await download).path(), "utf8");
  assert(csv.includes('"merchant_id","merchant_name","revenue"'));
  for (const merchant of originals) {
    assert(csv.includes(`"${merchant.merchant_id}"`));
    assert(csv.includes(`"${merchant.merchant_name}"`));
  }
  await page.screenshot({
    path: out + "/catalog-merchants-all.png",
    fullPage: true,
  });
  const target =
    originals.find((row) => row.merchant_id === "M000001") || originals[0];
  const filter = page.waitForResponse((reply) =>
    reply.url().includes("merchant_id=" + target.merchant_id),
  );
  await page
    .getByRole("combobox", { name: "Merchant CDC", exact: true })
    .selectOption(target.merchant_id);
  const scoped = await (await filter).json();
  assert.equal(scoped.merchants.length, 1);
  assert.equal(scoped.merchants[0].merchant_id, target.merchant_id);
  assert.equal(scoped.merchants[0].merchant_name, target.merchant_name);
  await expect(page.locator(".cdc-analysis-table tbody tr")).toHaveCount(1);
  await expect(
    page
      .locator(".cdc-analysis-table")
      .getByRole("cell", { name: target.merchant_name, exact: true }),
  ).toBeVisible();
  await expect(
    chart.locator(".recharts-wrapper > svg.recharts-surface"),
  ).toContainText(target.merchant_name.slice(0, 16));
  const widths = await chart
    .locator(".recharts-bar-rectangle path")
    .evaluateAll((paths) => paths.map((path) => path.getBBox().width));
  assert(widths.every((width) => width <= 65));
  await page.screenshot({
    path: out + "/catalog-one-original.png",
    fullPage: true,
  });
  await page
    .getByRole("link", {
      name: "Hồ sơ batch " + target.merchant_id,
      exact: true,
    })
    .click();
  await expect(page).toHaveURL(origin + "/merchants/" + target.merchant_id);
  await expect(
    page.getByRole("heading", {
      name: target.merchant_name,
      level: 1,
      exact: true,
    }),
  ).toBeVisible();
  await page.screenshot({
    path: out + "/catalog-batch-profile.png",
    fullPage: true,
  });
  await page.goto(
    origin +
      "/sales?source=cdc&window_minutes=15&merchant_id=" +
      target.merchant_id,
  );
  const stores = body.catalog.stores.filter(
    (row) => row.merchant_id === target.merchant_id,
  );
  await expect(
    page.getByRole("option", {
      name: stores[0].store_name + " · " + stores[0].store_id,
      exact: true,
    }),
  ).toBeAttached();
  const storeFilter = page.waitForResponse((reply) =>
    reply.url().includes("store_id=" + stores[0].store_id),
  );
  await page
    .getByRole("combobox", { name: "Cửa hàng CDC", exact: true })
    .selectOption(stores[0].store_id);
  const shop = await (await storeFilter).json();
  assert.equal(shop.stores[0].store_id, stores[0].store_id);
  assert.equal(shop.stores[0].store_name, stores[0].store_name);
  await page.setViewportSize({ width: 390, height: 844 });
  assert(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  );
  await page.screenshot({
    path: out + "/catalog-sales-mobile.png",
    fullPage: true,
  });
  assert.deepEqual(errors, []);
  assert(requests.every((url) => new URL(url).origin === origin));
  await writeFile(
    out + "/catalog-browser.json",
    JSON.stringify(
      {
        passed: true,
        catalog_id: body.catalog.catalog_id,
        original_merchants: originals,
        target,
        source_names_preserved: true,
        csv_has_original_ids_and_names: true,
        batch_profile_link: true,
        store_names_and_id_filter: true,
        mobile_overflow: false,
        same_origin: true,
        page_errors: errors,
      },
      null,
      2,
    ) + "\n",
  );
  console.log(
    "PASS original merchant/store names with raw IDs, CSV, batch profile link, filters/mobile/same-origin",
  );
} finally {
  await browser.close();
}
