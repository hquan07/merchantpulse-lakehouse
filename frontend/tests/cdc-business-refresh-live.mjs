// Real periodic CDC updates the existing Overview revenue chart, not the raw panel.
import { expect } from "@playwright/test";
import { launch } from "./live-browser.mjs";
import { mkdir, writeFile } from "node:fs/promises";
const origin = "http://127.0.0.1:28092",
  out = process.env.P10_EVIDENCE;
if (!out) throw new Error("P10_EVIDENCE required");
await mkdir(out, { recursive: true });
const browser = await launch({ headless: true });
try {
  const page = await browser.newPage();
  await page.goto(
    origin + "/overview?source=cdc&window_minutes=15&live_refresh=1",
  );
  const chart = page.getByRole("group", {
    name: "Diễn biến doanh thu CDC",
    exact: true,
  });
  await chart.locator(".recharts-wrapper > svg.recharts-surface").waitFor();
  const before = await (
    await page.request.get(
      origin + "/api/dashboard/realtime/analytics?window_minutes=15",
    )
  ).json();
  const response = await page.waitForResponse(
    async (r) => {
      if (!r.url().includes("/api/dashboard/realtime/analytics?")) return false;
      const body = await r.json();
      return (
        body.summary &&
        body.summary.revenue !== before.summary.revenue &&
        body.window_end !== before.window_end &&
        body.latest_event_at > before.latest_event_at
      );
    },
    { timeout: 180000 },
  );
  const after = await response.json();
  const [whole, fraction = ""] = after.summary.revenue.split(".");
  const tail = fraction.replace(/0+$/, "");
  const renderedRevenue =
    BigInt(whole).toLocaleString("vi-VN") + (tail ? "," + tail : "");
  await expect(page.locator(".metric-card strong").first()).toHaveText(
    renderedRevenue,
  );
  const expected = new Intl.DateTimeFormat("vi-VN", {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    timeZone: "Asia/Ho_Chi_Minh",
  }).format(new Date(after.chart.at(-1).bucket_start));
  await chart
    .locator(".chart-window label")
    .last()
    .getByText(expected, { exact: true })
    .waitFor();
  await writeFile(
    out + "/business-auto-refresh.json",
    JSON.stringify(
      {
        passed: true,
        before: before.window_end,
        after: after.window_end,
        before_revenue: before.summary.revenue,
        revenue: after.summary.revenue,
        rendered_revenue: renderedRevenue,
        producer: after.producer,
        latest_event_at: after.latest_event_at,
        rendered_last_bucket: expected,
      },
      null,
      2,
    ),
  );
  await page.screenshot({
    path: out + "/continuous-overview-refreshed.png",
    fullPage: true,
  });
  console.log(
    "PASS real CDC automatically updated existing Overview business revenue chart",
  );
} finally {
  await browser.close();
}
