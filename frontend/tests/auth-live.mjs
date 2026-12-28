import { chromium, expect } from "@playwright/test";
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";

const origin = process.env.MP_AUTH_TEST_ORIGIN;
const invitation = process.env.MP_AUTH_TEST_INVITE;
if (!origin || !invitation)
  throw new Error("Use an isolated test database and invitation.");
const browser = await chromium.launch();
try {
  const page = await browser.newPage({
    viewport: { width: 1440, height: 900 },
  });
  const name = "test_" + randomBytes(6).toString("hex");
  const password = randomBytes(18).toString("hex");
  const target = origin + "/sales?test=1";
  const button = (name) => page.getByRole("button", { name, exact: true });
  const field = (name) => page.getByLabel(name, { exact: true });
  await page.goto(target);
  await button("Đăng ký").click();
  for (const width of [1440, 1024, 390]) {
    await page.setViewportSize({ width, height: 844 });
    assert.ok(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
    );
  }
  await field("Tên đăng nhập").fill(name);
  await field("Mật khẩu").fill(password);
  await button("Hiện mật khẩu").click();
  assert.equal(await field("Mật khẩu").getAttribute("type"), "text");
  await field("Xác nhận mật khẩu").fill(password + "x");
  await field("Mã mời").fill(invitation);
  await page.locator(".auth-submit").click();
  await page.getByText("Mật khẩu xác nhận không khớp.").waitFor();
  await field("Xác nhận mật khẩu").fill(password);
  await page.locator(".auth-submit").click();
  await page.getByText(/Đăng ký thành công/).waitFor({ timeout: 7000 });
  assert.equal(await field("Tên đăng nhập").inputValue(), name);
  await field("Mật khẩu").fill(password);
  await page.locator(".auth-submit").click();
  await button("Đăng xuất").waitFor({ timeout: 7000 });
  await expect(
    page.getByRole("status", { name: "Chế độ truy cập" }),
  ).toHaveText("Chỉ xem");
  assert.equal(page.url(), target);
  for (const path of ["cases", "preview", "rules"]) {
    assert.equal(
      (
        await page.request.post(origin + "/api/workflow/" + path, { data: {} })
      ).status(),
      403,
    );
  }
  assert.equal(
    (await page.request.get(origin + "/api/workflow/rules")).status(),
    200,
  );
  await button("Đăng xuất").click();
  await field("Mật khẩu").waitFor();
  assert.equal(
    (await page.request.get(origin + "/api/dashboard/sales")).status(),
    401,
  );
  console.log("Registration, responsive layout, login, role and logout passed");
} finally {
  await browser.close();
}
