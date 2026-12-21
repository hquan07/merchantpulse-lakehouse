// Run against the isolated Next.js and Flask origins only.
const { chromium } = require("../../frontend/node_modules/playwright");
const fs = require("node:fs");
const api = Number(process.env.MP_API_PORT || 28490);
const web = Number(process.env.MP_WEB_PORT || 28492);
const output = process.argv[2];
async function main() {
  const browser = await chromium.launch({headless: true});
  try {
    const page = await browser.newPage();
    await page.goto(`http://127.0.0.1:${web}/overview`, {timeout: 90000});
    await page.getByText("Trạng thái CDC", {exact:true}).first().click({timeout:60000});
    await page.getByRole("button", {name:/Bật tự làm mới/}).click();
    const seen = new Set();
    const deadline = Date.now() + 360000;
    while (Date.now() < deadline) {
      const response = await fetch(`http://127.0.0.1:${api}/api/dashboard/realtime?window_minutes=15`);
      const data = await response.json();
      const apiAt = new Date().toISOString();
      const dom = await page.locator(".realtime-panel").first().evaluate(panel => ({
        count: panel.querySelector(".realtime-metrics strong")?.textContent,
        badge: panel.querySelector(".realtime-badge")?.textContent,
      }));
      const now = new Date().toISOString();
      for (const [stage, count, status, at] of [
        ["api", data.data?.transaction_count, data.status, apiAt],
        ["browser", dom.count, dom.badge, now],
      ]) {
        const id = [stage,count,status].join("/");
        if (seen.has(id)) continue;
        seen.add(id);
        fs.appendFileSync(output, JSON.stringify({stage,count,status,at})+"\n");
      }
      await page.waitForTimeout(1500);
    }
  } finally {
    await browser.close();
  }
}
main().catch(error => {console.error(error); process.exitCode=1;});
