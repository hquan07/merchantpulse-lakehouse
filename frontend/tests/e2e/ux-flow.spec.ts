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
  await expect(
    page.getByRole("navigation", { name: "Phạm vi khu vực" }),
  ).toHaveCount(0);
  await page
    .getByRole("button", { name: "Xem quận / huyện →" })
    .first()
    .click();
  await expect(page).toHaveURL(/geo_level=DISTRICT/);
  await expect(
    page
      .locator(".chart-panel .analysis-controls")
      .getByRole("navigation", { name: "Phạm vi khu vực" }),
  ).toBeVisible();
  await page
    .getByRole("navigation", { name: "Phạm vi khu vực" })
    .getByRole("button", { name: "Toàn bộ tỉnh / thành" })
    .click();
  await expect(page).toHaveURL(/geo_level=PROVINCE/);
  await expect(
    page.getByRole("button", { name: "CSV trang này" }),
  ).toBeEnabled();
  await expect(
    page.getByRole("navigation", { name: "Phạm vi khu vực" }),
  ).toHaveCount(0);
  await page.goto("/insights?view=alerts&merchant_id=M000001");
  await page.getByRole("button", { name: /Doanh thu giảm/ }).click();
  const dialog = page.getByRole("dialog", { name: "Điều tra cảnh báo" });
  await dialog
    .getByRole("combobox", { name: "Trạng thái", exact: true })
    .selectOption("acknowledged");
  await dialog.getByLabel("Người phụ trách").fill("Lan");
  await dialog.getByLabel("Ghi chú").fill("Kiểm tra POS");
  await dialog.getByRole("button", { name: "Lưu xử lý" }).click();
  await expect(dialog.getByText("Đã lưu xử lý.")).toBeVisible();
  await page.keyboard.press("Escape");
  await page.reload();
  await page.locator(".case-queue > summary").click();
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

test("merchant ranking mode survives reload and history and shares the chart controls", async ({
  page,
}) => {
  await page.goto("/merchants");
  const modes = page.locator(".chart-panel .ranking-modes");
  await expect(
    page.getByRole("button", { name: "CSV trang này" }),
  ).toBeEnabled();
  await expect(
    page.getByRole("combobox", { name: "Chỉ số biểu đồ", exact: true }),
  ).toHaveCount(0);
  await expect(page.locator(".comparison-panel")).toBeVisible();
  const order = await page.locator(".chart-panel").evaluate((chart) => {
    const comparison = document.querySelector(".comparison-panel")!;
    return !!(
      chart.compareDocumentPosition(comparison) &
      Node.DOCUMENT_POSITION_FOLLOWING
    );
  });
  expect(order).toBe(true);
  await modes.getByRole("button", { name: "Tăng trưởng", exact: true }).click();
  await expect(page).toHaveURL(/sort=growth_pct_desc/);
  await page.reload();
  await expect(
    modes.getByRole("button", { name: "Tăng trưởng", exact: true }),
  ).toHaveAttribute("aria-pressed", "true");
  await expect(page.locator(".chart-panel h2")).toHaveText(
    "Merchant tăng trưởng trong phạm vi",
  );
  await modes.getByRole("button", { name: "Suy giảm", exact: true }).click();
  await expect(page).toHaveURL(/sort=growth_pct_asc/);
  await page.goBack();
  await expect(
    modes.getByRole("button", { name: "Tăng trưởng", exact: true }),
  ).toHaveAttribute("aria-pressed", "true");
  const details = page.locator(".chart-panel .chart-data");
  await expect(details.locator("summary")).toContainText(
    "chọn merchant để xem hồ sơ",
  );
  await details.locator("summary").click();
  await details.locator("tbody .text-button").first().click();
  await expect(page).toHaveURL(/\/merchants\/M\d+/);
});

test("selected merchant names survive pagination and the identity stays pinned on mobile", async ({
  page,
}) => {
  await page.goto("/merchants");
  await page.getByLabel("So sánh M000001", { exact: true }).check();
  await page.getByRole("button", { name: "Sau →" }).click();
  await page.getByLabel("So sánh M000026", { exact: true }).check();
  await page.reload();
  const comparison = page.getByRole("region", { name: "So sánh merchant" });
  await expect(comparison.getByRole("table")).toBeVisible();
  await expect(
    comparison.getByRole("button", { name: "Bỏ so sánh M000001" }),
  ).toContainText("Merchant thử nghiệm 1");
  await expect(comparison.locator("thead")).toContainText(
    "Merchant thử nghiệm 26",
  );
  await page.setViewportSize({ width: 390, height: 900 });
  const table = page.locator(".merchant-ranking-table");
  await expect(
    table.locator("tbody .merchant-identity-name").first(),
  ).toContainText("Merchant thử nghiệm 26");
  const scroller = table.locator("..");
  const identity = table.locator("tbody .merchant-column-merchant_id").first();
  const before = (await identity.boundingBox())!;
  await scroller.evaluate((el) => {
    el.scrollLeft = 300;
  });
  const after = (await identity.boundingBox())!;
  expect(Math.abs(before.x - after.x)).toBeLessThan(1);
  expect(after.x + after.width).toBeLessThan(390);
  await expect(table.getByLabel("So sánh M000026")).toBeVisible();
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true);
  await page.getByLabel("So sánh M000026", { exact: true }).uncheck();
  await expect(comparison.getByRole("table")).toHaveCount(0);
});
