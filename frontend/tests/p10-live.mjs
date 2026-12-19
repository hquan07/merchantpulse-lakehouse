// Explicit opt-in: tests externally started P10 servers on dedicated loopback ports.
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
  const requests = [],
    errors = [];
  page.on("request", (r) => requests.push(r.url()));
  page.on("pageerror", (e) => errors.push(e.message));
  await page.goto(origin + "/overview");
  await page.getByText("Trạng thái CDC", { exact: true }).click();
  const panel = page.getByRole("region", { name: "Giao dịch mới từ CDC" });
  await panel.waitFor();
  const snapshot = await (
    await page.request.get(origin + "/api/dashboard/realtime?window_minutes=15")
  ).json();
  const label = {
    fresh: "Mới",
    stale: "Đang cũ",
    unavailable: "Không khả dụng",
  }[snapshot.status];
  await panel.getByText(label, { exact: true }).waitFor();
  let batch;
  if (process.env.P10_REQUIRE_BATCH === "1") {
    const result = await page.request.get(
      origin + "/api/dashboard/overview?start=2026-11-01&end=2026-11-30",
    );
    batch = await result.json();
    if (!result.ok() || batch.summary?.[0]?.revenue !== "165520930000.00")
      throw new Error("Batch report did not match the retained baseline");
    await page.waitForFunction(
      () => document.querySelectorAll(".metric-grid .metric-card").length > 0,
    );
    if (await page.getByText("Không tải được báo cáo", { exact: true }).count())
      throw new Error("Batch UI reported an error");
    await page.screenshot({
      path: out + "/combined-dashboard.png",
      fullPage: true,
    });
  }
  if (
    process.env.P10_EXPECT_STATUS &&
    snapshot.status !== process.env.P10_EXPECT_STATUS
  )
    throw new Error(JSON.stringify(snapshot));
  if (snapshot.data) {
    const amount = snapshot.data.amount_total.split(".");
    const formatted =
      BigInt(amount[0]).toLocaleString("vi-VN") +
      (amount[1]?.replace(/0+$/, "")
        ? "," + amount[1].replace(/0+$/, "")
        : "") +
      " ₫";
    await panel.getByText(formatted, { exact: true }).waitFor();
  }
  const toggle = panel.getByRole("button", {
    name: "Bật tự làm mới · 15 giây",
  });
  await toggle.click();
  await panel.getByRole("button", { name: "Tạm dừng tự làm mới" }).click();
  await panel.screenshot({ path: out + "/panel-" + snapshot.status + ".png" });
  await page.setViewportSize({ width: 390, height: 844 });
  if (
    await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)
  )
    throw new Error("Horizontal overflow");
  await panel.screenshot({
    path: out + "/panel-mobile-" + snapshot.status + ".png",
  });
  if (
    requests.some(
      (url) => url.startsWith("http") && new URL(url).origin !== origin,
    )
  )
    throw new Error("Browser left same origin");
  if (errors.length) throw new Error(errors.join("\n"));
  await writeFile(
    out + "/browser-" + snapshot.status + ".json",
    JSON.stringify(
      { passed: true, snapshot, batch, requests, errors },
      null,
      2,
    ),
  );
  console.log(
    JSON.stringify({
      passed: true,
      status: snapshot.status,
      requests: requests.length,
    }),
  );
} finally {
  await browser.close();
}
