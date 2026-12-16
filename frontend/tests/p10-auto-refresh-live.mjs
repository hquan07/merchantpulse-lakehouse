// Observe real API/UI changes while an explicitly started finite P10 producer runs.
import { chromium } from "@playwright/test";
import { mkdir, writeFile } from "node:fs/promises";
const origin = "http://127.0.0.1:8092";
const out = process.env.P10_EVIDENCE;
if (!out) throw new Error("P10_EVIDENCE required");
await mkdir(out, { recursive: true });
const browser = await chromium.launch({ headless: true });
try {
  const page = await browser.newPage({
    viewport: { width: 1440, height: 1000 },
  });
  const changes = [],
    errors = [];
  page.on("pageerror", (e) => errors.push(e.message));
  page.on("response", async (response) => {
    if (!response.url().startsWith(origin + "/api/dashboard/realtime?")) return;
    try {
      const body = await response.json();
      if (body.status !== "fresh" || !body.data) return;
      const previous = changes.at(-1);
      if (
        !previous ||
        previous.data.transaction_count !== body.data.transaction_count ||
        previous.data.amount_total !== body.data.amount_total
      ) {
        changes.push(body);
        console.log(
          JSON.stringify({
            change: changes.length,
            data: body.data,
            latest_event_at: body.latest_event_at,
          }),
        );
      }
    } catch {}
  });
  await page.goto(origin + "/overview");
  const panel = page.getByRole("region", { name: "Giao dịch mới từ CDC" });
  await panel.getByRole("button", { name: "Bật tự làm mới · 15 giây" }).click();
  const deadline = Date.now() + 240_000;
  while (changes.length < 3 && Date.now() < deadline)
    await new Promise((resolve) => setTimeout(resolve, 1000));
  if (changes.length < 3)
    throw new Error("Did not observe three different live summaries");
  const latest = changes.at(-1);
  await panel
    .locator(".realtime-metrics > div")
    .first()
    .getByText(latest.data.transaction_count.toLocaleString("vi-VN"), {
      exact: true,
    })
    .waitFor();
  if (errors.length) throw new Error(errors.join("\n"));
  await panel.screenshot({ path: out + "/auto-refresh-changed.png" });
  await writeFile(
    out + "/auto-refresh-changes.json",
    JSON.stringify({ passed: true, changes, errors }, null, 2),
  );
  console.log(
    "PASS real polling changed rendered metrics twice without manual reload",
  );
} finally {
  await browser.close();
}
