// Real Next/Flask/Trino chart verification, no mocked business response.
import { chromium } from "@playwright/test";
import { mkdir, readFile, writeFile } from "node:fs/promises";
const origin = "http://127.0.0.1:28092";
const out = process.env.P10_EVIDENCE;
if (!out) throw new Error("P10_EVIDENCE required");
await mkdir(out, { recursive: true });
const browser = await chromium.launch({ headless: true });
try {
  const page = await browser.newPage({
    viewport: { width: 1440, height: 1100 },
  });
  const errors = [],
    requests = [],
    windows = [];
  page.on("pageerror", (e) => errors.push(e.message));
  page.on("request", (r) => requests.push(r.url()));
  await page.goto(origin + "/overview?cdc_detail=1");
  const panel = page.getByRole("region", { name: "Giao dịch mới từ CDC" });
  const counts = panel.getByRole("group", {
    name: "Giao dịch CDC theo phút",
    exact: true,
  });
  const amount = panel.getByRole("group", {
    name: "Amount CDC theo phút",
    exact: true,
  });
  await amount.locator(".recharts-wrapper > svg.recharts-surface").waitFor();
  const originalUrl = page.url();
  for (const minutes of [5, 60, 15]) {
    const pending = page.waitForResponse((r) =>
      r.url().includes(`/api/dashboard/realtime?window_minutes=${minutes}`),
    );
    await panel
      .getByRole("combobox", { name: "Cửa sổ CDC" })
      .selectOption(String(minutes));
    const response = await pending;
    const body = await response.json();
    if (
      !response.ok() ||
      body.series_status !== "available" ||
      body.series.length !== minutes
    )
      throw new Error(JSON.stringify(body));
    await page.waitForFunction((length) => {
      const widgets = document.querySelectorAll(
        ".realtime-charts .chart-widget",
      );
      return (
        widgets.length === 2 &&
        [...widgets].every(
          (widget) => widget.querySelectorAll("tbody tr").length === length,
        )
      );
    }, minutes);
    await amount
      .locator("tbody tr")
      .nth(minutes - 1)
      .waitFor({ state: "attached" });
    if ((await counts.locator("tbody tr").count()) !== minutes)
      throw new Error("Wrong chart coverage");
    if (page.url() !== originalUrl)
      throw new Error("CDC selection changed batch filters");
    const countSum = body.series.reduce((a, p) => a + p.transaction_count, 0);
    if (countSum !== body.data.transaction_count)
      throw new Error("Count chart mismatch");
    windows.push({
      minutes,
      status: body.status,
      summary: body.data,
      window_end: body.window_end,
    });
  }
  for (const kind of ["CSV", "SVG", "PNG"]) {
    const pending = page.waitForEvent("download");
    await amount
      .getByRole("button", { name: "Tải " + kind, exact: true })
      .click();
    const download = await pending;
    await download.saveAs(out + "/cdc-amount." + kind.toLowerCase());
  }
  const csv = await readFile(out + "/cdc-amount.csv", "utf8");
  const rows = csv.trim().split("\r\n").slice(1);
  if (rows.length !== 15) throw new Error("CSV lost buckets");
  const cents = (value) => {
    const [whole, fraction = ""] = value.split(".");
    return BigInt(whole) * 100n + BigInt(fraction.padEnd(2, "0"));
  };
  const sum = rows.reduce(
    (total, row) => total + cents(row.match(/"([^\"]*)"$/)[1]),
    0n,
  );
  if (sum !== cents(windows.at(-1).summary.amount_total))
    throw new Error("CSV precision/total mismatch");
  await counts
    .getByRole("button", { name: "Thu phóng vào", exact: true })
    .click();
  await counts.getByRole("button", { name: "Khôi phục vùng xem" }).click();
  await amount.getByRole("button", { name: "Phóng to biểu đồ" }).click();
  await page.getByRole("dialog").waitFor();
  await page.keyboard.press("Escape");
  await amount.waitFor();
  await panel.screenshot({ path: out + "/cdc-charts-desktop.png" });
  await page.setViewportSize({ width: 390, height: 844 });
  if (
    await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)
  )
    throw new Error("Mobile horizontal overflow");
  await panel.screenshot({ path: out + "/cdc-charts-mobile.png" });
  const batch = await (
    await page.request.get(
      origin + "/api/dashboard/overview?start=2026-11-01&end=2026-11-30",
    )
  ).json();
  if (batch.summary?.[0]?.revenue !== "165520930000.00")
    throw new Error("Batch parity changed");
  if (errors.length) throw new Error(errors.join("\n"));
  if (
    requests.some(
      (url) => url.startsWith("http") && new URL(url).origin !== origin,
    )
  )
    throw new Error("Browser left same origin");
  await writeFile(
    out + "/charts-browser.json",
    JSON.stringify(
      {
        passed: true,
        windows,
        errors,
        requests,
        csv_exact: true,
        batch_revenue: batch.summary[0].revenue,
      },
      null,
      2,
    ),
  );
  console.log(
    "PASS real CDC charts5/15/60, exact CSV, SVG/PNG, zoom/dialog, mobile, same origin and batch",
  );
} finally {
  await browser.close();
}
