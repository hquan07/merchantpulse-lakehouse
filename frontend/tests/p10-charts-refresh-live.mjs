// Observe a real publication advance both the chart payload and its visible time axis.
import { chromium } from "@playwright/test";
import { mkdir, writeFile } from "node:fs/promises";
const out = process.env.P10_EVIDENCE;
if (!out) throw new Error("P10_EVIDENCE required");
await mkdir(out, { recursive: true });
const browser = await chromium.launch({ headless: true });
try {
  const page = await browser.newPage();
  const origin = "http://127.0.0.1:28092";
  await page.goto(origin + "/overview?cdc_detail=1");
  const panel = page.getByRole("region", { name: "Giao dịch mới từ CDC" });
  const chart = panel.getByRole("group", {
    name: "Amount CDC theo phút",
    exact: true,
  });
  await chart.locator(".recharts-wrapper > svg.recharts-surface").waitFor();
  const before = await (
    await page.request.get(origin + "/api/dashboard/realtime?window_minutes=15")
  ).json();
  const next = page.waitForResponse(
    async (r) => {
      if (!r.url().includes("/api/dashboard/realtime?window_minutes=15"))
        return false;
      const body = await r.json();
      return (
        body.series_status === "available" &&
        body.window_end !== before.window_end &&
        body.latest_event_at > before.latest_event_at
      );
    },
    { timeout: 180000 },
  );
  await panel.getByRole("button", { name: "Bật tự làm mới · 15 giây" }).click();
  const after = await (await next).json();
  const expected = new Intl.DateTimeFormat("vi-VN", {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    timeZone: "Asia/Ho_Chi_Minh",
  }).format(new Date(after.series.at(-1).bucket_start));
  await chart
    .locator(".chart-window label")
    .last()
    .getByText(expected, { exact: true })
    .waitFor();
  await writeFile(
    out + "/auto-refresh-series.json",
    JSON.stringify(
      {
        passed: true,
        before: before.window_end,
        after: after.window_end,
        latest_event_at: after.latest_event_at,
        rendered_last_bucket: expected,
      },
      null,
      2,
    ),
  );
  console.log(
    "PASS chart payload and visible time axis advanced automatically after real CDC publication",
  );
} finally {
  await browser.close();
}
