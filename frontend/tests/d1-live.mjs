// Read-only browser acceptance against the retained synthetic batch and CDC projection.
import assert from "node:assert/strict";
import { mkdir, writeFile } from "node:fs/promises";
import { chromium } from "@playwright/test";

const origin = process.env.D1_BASE_URL || "http://127.0.0.1:28092";
const out = process.env.D1_EVIDENCE;
assert(out, "Set D1_EVIDENCE to a local output directory");
await mkdir(out, { recursive: true });

const browser = await chromium.launch({ headless: true });
try {
  const page = await browser.newPage({
    viewport: { width: 1440, height: 960 },
  });
  const errors = [],
    requests = [];
  page.on("pageerror", (error) => errors.push(error.message));
  page.on("request", (request) => {
    if (new URL(request.url()).pathname.startsWith("/api/"))
      requests.push(new URL(request.url()).pathname);
  });
  const read = async (path) => {
    const response = await page.request.get(origin + path);
    assert.equal(response.status(), 200, path);
    return response.json();
  };
  const batch = await read("/api/freshness/batch");
  const cdc = await read("/api/dashboard/realtime?window_minutes=15");
  const insights = await read("/api/insights/metadata");
  const metadata = await read("/api/metadata");
  assert.equal(batch.status, "complete");
  assert.equal(batch.coverage.complete_days, 61);
  assert.equal(batch.coverage.expected_days, 61);
  assert(["fresh", "stale", "unavailable"].includes(cdc.status));
  assert(insights.run_id);

  await page.goto(origin + "/overview");
  await page.getByRole("button", { name: "CSV trang này" }).waitFor();
  await page.waitForLoadState("networkidle");
  const initialRequests = requests.length;
  assert(!requests.includes("/api/freshness/batch"));
  const trigger = page.getByRole("button", { name: "Độ mới dữ liệu" });
  await trigger.click();
  const center = page.getByRole("dialog", { name: "Độ mới dữ liệu" });
  await center.getByText("61/61 ngày đủ").waitFor();
  await center
    .getByRole("region", { name: "CDC · cửa sổ 15 phút" })
    .getByText(
      { fresh: "Mới", stale: "Đã cũ", unavailable: "Không khả dụng" }[
        cdc.status
      ],
      { exact: true },
    )
    .waitFor();
  await center
    .getByRole("region", { name: "Insights" })
    .getByText(insights.status === "stale" ? "Đã cũ" : "Đã công bố", {
      exact: true,
    })
    .waitFor();
  const sizes = [360, 768, 1280, 1440];
  for (const width of sizes) {
    await page.setViewportSize({ width, height: 900 });
    assert(
      await center.evaluate((el) => el.scrollWidth <= el.clientWidth + 1),
      "center overflow " + width,
    );
    assert(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
      "page overflow " + width,
    );
    await page.screenshot({ path: `${out}/freshness-${width}.png` });
  }
  await page.keyboard.press("Escape");
  assert(await trigger.evaluate((el) => document.activeElement === el));
  const batchRequests = () =>
    requests.filter((path) => path === "/api/freshness/batch").length;
  assert.equal(batchRequests(), 1);
  await trigger.click();
  assert.equal(batchRequests(), 1);
  const refreshed = page.waitForResponse(
    (response) => new URL(response.url()).pathname === "/api/freshness/batch",
  );
  await center.getByRole("button", { name: "Kiểm tra lại" }).click();
  assert.equal((await refreshed).status(), 200);
  await center.getByText("61/61 ngày đủ").waitFor();
  assert.equal(batchRequests(), 2);
  await page.keyboard.press("Escape");
  for (const width of [1440, 360]) {
    await page.setViewportSize({ width, height: 950 });
    await page.screenshot({ path: `${out}/overview-${width}.png` });
  }
  await page.setViewportSize({ width: 1440, height: 960 });
  const province = String(metadata.provinces[0].province_code);
  await page.goto(
    origin + "/overview?province_code=" + encodeURIComponent(province),
  );
  const savedTrigger = page.getByRole("button", {
    name: "Bộ lọc đã lưu",
    exact: true,
  });
  await savedTrigger.click();
  const saved = page.getByRole("dialog", { name: "Bộ lọc đã lưu" });
  await saved.getByLabel("Tên bộ lọc").fill("Khu vực thử nghiệm");
  await saved.getByRole("button", { name: "Lưu bộ lọc hiện tại" }).click();
  await saved
    .getByRole("button", { name: "Áp dụng Khu vực thử nghiệm" })
    .waitFor();
  await page.screenshot({ path: out + "/saved-1440.png" });
  await page.setViewportSize({ width: 360, height: 900 });
  assert(
    await saved.evaluate((el) => el.scrollWidth <= el.clientWidth + 1),
    "saved overflow",
  );
  await page.screenshot({ path: out + "/saved-360.png" });
  await page.keyboard.press("Escape");
  await page.goto(origin + "/overview?search=Shared");
  await savedTrigger.click();
  assert.equal(new URL(page.url()).searchParams.get("search"), "Shared");
  await saved
    .getByRole("button", { name: "Áp dụng Khu vực thử nghiệm" })
    .click();
  await page.waitForURL(
    (url) => url.searchParams.get("province_code") === province,
  );
  const applied = new URL(page.url()).searchParams;
  assert.equal(applied.get("search"), null);
  assert.equal(applied.get("page"), "1");
  assert.deepEqual(errors, []);
  await writeFile(
    out + "/d1-live.json",
    JSON.stringify(
      {
        batch: { status: batch.status, coverage: batch.coverage },
        cdc: {
          status: cdc.status,
          window: 15,
          watermark: cdc.source_watermark_at,
        },
        insights: { status: insights.status, data_date: insights.data_date },
        widths: sizes,
        initialApiRequests: initialRequests,
        freshnessRequests: batchRequests(),
        localFilterApply: true,
        focusRestored: true,
        errors,
      },
      null,
      2,
    ) + "\n",
  );
} finally {
  await browser.close();
}
