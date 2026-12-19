import { test, expect } from "@playwright/test";
test("draft filters, chips, reset, advanced fields and persisted collapse", async ({
  page,
}) => {
  await page.goto("/overview");
  await expect(
    page.getByRole("button", { name: "CSV trang này" }),
  ).toBeEnabled();
  const filter = page.locator(".filters");
  await filter.getByLabel("Tìm theo tên").fill("nháp");
  await expect(
    page.getByRole("status").filter({ hasText: "chưa áp dụng" }),
  ).toBeVisible();
  expect(new URL(page.url()).searchParams.has("search")).toBe(false);
  await filter.locator(".advanced-switch summary").click();
  await filter.getByLabel("Mã merchant", { exact: true }).fill("M000001");
  await filter
    .getByRole("combobox", { name: "Tỉnh / thành", exact: true })
    .selectOption("HCM");
  await filter.getByRole("button", { name: "Áp dụng bộ lọc" }).click();
  await expect(page).toHaveURL(/merchant_id=M000001/);
  await filter.getByRole("button", { name: "Xóa Mã merchant" }).click();
  await expect(page).not.toHaveURL(/merchant_id=/);
  await expect(page).toHaveURL(/province_code=HCM/);
  await filter.getByRole("button", { name: "Ẩn bộ lọc" }).click();
  await page.reload();
  await expect(
    filter.getByRole("button", { name: "Hiện bộ lọc" }),
  ).toBeVisible();
  await expect(filter.locator(".filter-fields")).not.toBeVisible();
  await filter.getByRole("button", { name: "Đặt lại bộ lọc" }).click();
  await expect(page).not.toHaveURL(/province_code=/);
  await page.goBack();
  await expect(page).toHaveURL(/province_code=HCM/);
});
test("merchant comparison keeps selections through pages and reload with same period", async ({
  page,
}) => {
  await page.goto("/merchants");
  await expect(
    page.getByRole("button", { name: "CSV trang này" }),
  ).toBeEnabled();
  await page.getByLabel("So sánh M000001", { exact: true }).check();
  await page.getByRole("button", { name: "Sau →" }).click();
  await page.getByLabel("So sánh M000026", { exact: true }).check();
  await page.reload();
  const panel = page.getByRole("region", { name: "So sánh merchant" });
  await expect(panel.getByRole("table")).toBeVisible();
  await expect(panel).toContainText("Tỷ lệ thành công");
  await expect(
    page.getByLabel("So sánh M000026", { exact: true }),
  ).toBeChecked();
  await panel.getByRole("button", { name: "Bỏ so sánh M000026" }).click();
  await expect(panel).toContainText("1/4");
});
test("region breadcrumb and stored alert investigation retain scope and notes", async ({
  page,
}) => {
  await page.goto("/regions");
  await expect(
    page.getByRole("button", { name: "CSV trang này" }),
  ).toBeEnabled();
  await page
    .getByRole("button", { name: "Xem quận / huyện →" })
    .first()
    .click();
  await expect(page).toHaveURL(/geo_level=DISTRICT/);
  await page
    .getByRole("navigation", { name: "Phạm vi khu vực" })
    .getByRole("button", { name: "Toàn bộ tỉnh / thành" })
    .click();
  await expect(page).toHaveURL(/geo_level=PROVINCE/);
  await page.goto("/insights?view=alerts&merchant_id=M000001");
  await page.getByRole("button", { name: /Doanh thu giảm/ }).click();
  const dialog = page.getByRole("dialog", { name: "Điều tra cảnh báo" });
  await dialog
    .getByRole("combobox", { name: "Trạng thái", exact: true })
    .selectOption("Đang xử lý");
  await dialog.getByLabel("Ghi chú").fill("Kiểm tra POS");
  await dialog.getByRole("button", { name: "Lưu xử lý" }).click();
  await page.keyboard.press("Escape");
  await page.locator(".case-queue summary").click();
  await page.getByRole("button", { name: "Tiếp tục điều tra" }).click();
  await expect(dialog.getByLabel("Ghi chú")).toHaveValue("Kiểm tra POS");
  await page.keyboard.press("Escape");
  await page
    .getByRole("link", { name: "M000001", exact: true })
    .first()
    .click();
  await expect(
    page.getByRole("heading", { name: "Cảnh báo liên quan" }),
  ).toBeVisible();
});
for (const width of [1440, 1024, 768, 390])
  test(`workflow fits ${width}px`, async ({ page }) => {
    await page.setViewportSize({ width, height: 1000 });
    const errors: string[] = [];
    page.on("pageerror", (error) => errors.push(error.message));
    for (const path of [
      "/overview",
      "/sales",
      "/merchants",
      "/regions",
      "/pos-reconciliation",
      "/insights",
      "/merchants/M000001",
    ]) {
      await page.goto(path);
      await expect(page.locator("h1").first()).toBeVisible();
      await expect(page.locator(".loading")).toHaveCount(0);
      expect(
        await page.evaluate(
          () => document.documentElement.scrollWidth <= innerWidth,
        ),
      ).toBe(true);
      if (width === 390 && path === "/overview")
        await expect(
          page.getByRole("button", { name: "Hiện bộ lọc" }),
        ).toBeVisible();
      if (path === "/overview" || path === "/insights")
        await page.screenshot({
          path: test.info().outputPath(`${path.slice(1)}-${width}.png`),
          fullPage: true,
        });
    }
    expect(errors).toEqual([]);
  });

test("navigation reuses metadata and report refresh starts before metadata returns", async ({
  page,
}) => {
  let count = 0;
  page.on("request", (r) => {
    if (new URL(r.url()).pathname === "/api/metadata") count++;
  });
  await page.goto("/overview");
  await expect(
    page.getByRole("button", { name: "CSV trang này" }),
  ).toBeEnabled();
  await page
    .locator(".sidebar")
    .getByRole("link", { name: "Doanh thu", exact: true })
    .click();
  await expect(
    page.getByRole("button", { name: "CSV trang này" }),
  ).toBeEnabled();
  expect(count).toBe(1);
  let release!: () => void;
  const gate = new Promise<void>((done) => {
    release = done;
  });
  await page.route("**/api/metadata", async (route) => {
    await gate;
    await route.continue();
  });
  try {
    const requests = Promise.all([
      page.waitForRequest((r) => new URL(r.url()).pathname === "/api/metadata"),
      page.waitForRequest(
        (r) => new URL(r.url()).pathname === "/api/dashboard/sales",
      ),
    ]);
    await page.getByRole("button", { name: "Tải lại dữ liệu" }).click();
    await requests;
    await expect(
      page.getByRole("button", { name: "CSV trang này" }),
    ).toBeEnabled();
    expect(count).toBe(2);
  } finally {
    release();
  }
});
