// Requires MP_DASHBOARD_LOGIN=1, an isolated, empty MP_CASE_DB, a retained published demo run and an operator account.
import { chromium, expect } from "@playwright/test";
import assert from "node:assert/strict";
const origin = process.env.MP_WORKFLOW_TEST_URL;
assert(origin && /^http:\/\/127\.0\.0\.1:\d+$/.test(origin));
const browser = await chromium.launch();
try {
  const signIn = async (p) => {
    const login = await p.request.post(origin + "/api/auth/login", {
      headers: { Origin: origin },
      data: {
        name: process.env.MP_WORKFLOW_USER,
        password: process.env.MP_WORKFLOW_PASSWORD,
      },
    });
    assert(login.ok(), "Set MP_WORKFLOW_USER and MP_WORKFLOW_PASSWORD");
  };
  const page = await browser.newPage();
  await signIn(page);
  page.setDefaultTimeout(45000);
  const before = await page.request.get(origin + "/api/workflow/cases");
  assert.deepEqual(
    (await before.json()).rows,
    [],
    "Use a fresh SQLite fixture",
  );
  const open = async (p) => {
    await p.goto(origin + "/insights?view=alerts");
    await p.locator(".insights-signal").first().click();
    const dialog = p.getByRole("dialog");
    await dialog.locator("textarea:enabled").waitFor();
    return dialog;
  };
  const first = await open(page);
  const other = await browser.newPage();
  await signIn(other);
  const second = await open(other);
  async function save(dialog, status, reason) {
    await dialog.getByLabel("Người phụ trách").fill("Demo");
    await dialog.getByLabel("Trạng thái").selectOption(status);
    if (reason) await dialog.getByLabel("Lý do").fill(reason);
    await dialog.getByRole("button", { name: "Lưu xử lý" }).click();
  }
  await first.getByLabel("Ghi chú").fill("Đối chiếu tổng tiền");
  await save(first, "acknowledged");
  await first.getByText("Đã lưu xử lý.").waitFor();
  await save(second, "acknowledged");
  await second.getByText(/tab khác/).waitFor();
  await other.close();
  await page.reload();
  await page.locator(".case-queue > summary").click();
  await page.getByRole("button", { name: "Tiếp tục điều tra" }).first().click();
  await expect(first.getByLabel("Ghi chú")).toHaveValue("Đối chiếu tổng tiền");
  for (const [i, status, reason] of [
    [2, "investigating"],
    [3, "resolved", "Đã xác minh"],
    [4, "investigating", "Có thêm dữ liệu"],
  ]) {
    await save(first, status, reason);
    await expect(first.locator(".case-journal li")).toHaveCount(i);
  }
  if (process.env.MP_SCREENSHOT)
    await page.screenshot({ path: process.env.MP_SCREENSHOT });
  await page.keyboard.press("Escape");
  const queue = page.locator(".case-queue");
  await queue.getByLabel("Trạng thái hồ sơ").selectOption("investigating");
  await expect(queue.getByText("Tiếp tục điều tra")).toHaveCount(1);
  const form = page.locator(".case-thresholds");
  await form.locator("summary").click();
  const merchant = (
    await (await page.request.get(origin + "/api/workflow/cases")).json()
  ).rows[0].alert.merchant_id;
  await form.locator("[name=merchant_id]").fill(merchant);
  await form.locator("[name=threshold]").fill("999999999999");
  await form.getByText("Xem trước tác động").click();
  await form.getByText("Lưu và đánh giá").click();
  await form.getByText(/Đã lưu phiên bản/).waitFor();
  const result = await (
    await page.request.get(origin + "/api/workflow/rules")
  ).json();
  assert(result.rows[0].created > 0);
  console.log(
    JSON.stringify({
      history: 4,
      conflict: true,
      reload: true,
      created: result.rows[0].created,
    }),
  );
} finally {
  await browser.close();
}
