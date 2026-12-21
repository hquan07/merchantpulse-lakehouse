import { test, expect } from "@playwright/test";
test("production proxy preserves status and raw values", async ({
  request,
}) => {
  const response = await request.get(
    "/api/dashboard/overview?merchant_id=INVALID",
  );
  expect(response.status()).toBe(400);
  expect((await response.json()).error).toContain("không hợp lệ");
  expect(
    (await request.get("/api/dashboard/overview?merchant_id=DOWN")).status(),
  ).toBe(503);
  const data = await (await request.get("/api/dashboard/overview")).json();
  expect(data.summary[0].revenue).toBe("123456789012345.25");
});
test("overview filters, page, URL history, precision, dialog and CSV", async ({
  page,
}) => {
  const errors: string[] = [];
  page.on("pageerror", (e) => errors.push(e.message));
  const origins = new Set<string>();
  page.on("request", (r) => origins.add(new URL(r.url()).origin));
  await page.goto("/overview");
  await expect(
    page.getByRole("heading", { name: "Tổng quan hoạt động" }),
  ).toBeVisible();
  await expect(
    page.getByText("123.456.789.012.345,25", { exact: true }).first(),
  ).toBeVisible();
  await page
    .getByRole("button", { name: /Chi tiết chỉ số/ })
    .first()
    .click();
  await expect(page.getByRole("dialog")).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(page.getByRole("dialog")).not.toBeVisible();
  await expect(page.getByRole("button", { name: "Sau →" })).toBeEnabled();
  await page.locator(".advanced-switch summary").click();
  await page
    .getByRole("textbox", { name: "Mã merchant", exact: true })
    .fill("M000001");
  await page.getByRole("button", { name: "Áp dụng bộ lọc" }).click();
  await expect(page).toHaveURL(/page=1/);
  await page.goBack();
  await expect(page).not.toHaveURL(/merchant_id=M000001/);
  await expect(page.getByText("Trang 1 / 2")).toBeVisible();
  const download = page.waitForEvent("download");
  await page.getByRole("button", { name: "CSV trang này" }).click();
  expect((await download).suggestedFilename()).toContain("page-1");
  expect([...origins]).toEqual([new URL(page.url()).origin]);
  expect(errors).toEqual([]);
});
test("all screens, latest profile, region drill-down, POS and null coverage", async ({
  page,
}) => {
  for (const path of [
    "/sales",
    "/merchants",
    "/regions",
    "/pos-reconciliation",
  ]) {
    await page.goto(path);
    await expect(
      page.getByRole("button", { name: "CSV trang này" }),
    ).toBeEnabled();
  }
  await expect(
    page.getByText("GD đối soát", { exact: true }).first(),
  ).toBeVisible();
  await page
    .getByRole("combobox", { name: "Trạng thái", exact: true })
    .selectOption("EXCEPTIONS");
  await page.getByRole("button", { name: "Áp dụng bộ lọc" }).click();
  await expect(page).toHaveURL(/recon_status=EXCEPTIONS/);
  await page.goto("/regions");
  await page.getByRole("button", { name: "Xem quận / huyện →" }).click();
  await expect(page).toHaveURL(/geo_level=DISTRICT/);
  await page.goto("/merchants");
  await page.getByRole("link", { name: "M000001", exact: true }).click();
  await expect(page.locator(".profile-banner .scope-pill")).toContainText(
    "2026-11-30",
  );
  await expect(page.getByText("Dòng tiền ổn định (fixture)")).toBeVisible();
  await page.goto("/sales");
  await expect(page.getByText(/Chưa đủ dữ liệu kỳ/)).toBeVisible();
  await expect(
    page.getByRole("cell", { name: "—", exact: true }),
  ).toBeVisible();
});
test("empty and API errors offer recovery", async ({ page }) => {
  await page.goto("/overview?merchant_id=EMPTY");
  await expect(
    page.getByText("Không có dữ liệu phù hợp. Hãy đổi bộ lọc."),
  ).toBeVisible();
  await page.goto("/overview?merchant_id=DOWN");
  await expect(
    page.getByRole("alert").filter({ hasText: "Không tải được báo cáo" }),
  ).toContainText("Trino is unavailable");
  await expect(page.getByRole("button", { name: "Thử lại" })).toBeVisible();
});
test("tablet menu, responsive width and screenshots", async ({ page }) => {
  await page.goto("/overview");
  await expect(
    page.getByRole("button", { name: "CSV trang này" }),
  ).toBeEnabled();
  await page.screenshot({
    path: "test-results/overview-desktop.png",
    fullPage: true,
  });
  await page.setViewportSize({ width: 768, height: 1024 });
  await page.getByRole("button", { name: "Mở menu" }).click();
  await expect(page.getByRole("dialog")).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(page.getByRole("dialog")).not.toBeVisible();
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= window.innerWidth,
    ),
  ).toBe(true);
  await page.screenshot({
    path: "test-results/overview-tablet.png",
    fullPage: true,
  });
});
