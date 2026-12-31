import { expect, test } from "@playwright/test";

test("saved batch filters survive reload, stay route-local and respect shared URLs", async ({
  page,
}) => {
  await page.goto("/overview?province_code=HCM&page=2");
  await expect(
    page.getByRole("button", { name: "CSV trang này" }),
  ).toBeEnabled();
  const trigger = page.getByRole("button", {
    name: "Bộ lọc đã lưu",
    exact: true,
  });
  await trigger.click();
  const dialog = page.getByRole("dialog", { name: "Bộ lọc đã lưu" });
  await dialog.getByLabel("Tên bộ lọc", { exact: true }).fill("Miền Nam");
  await dialog.getByRole("button", { name: "Lưu bộ lọc hiện tại" }).click();
  await expect(
    dialog.getByRole("button", { name: "Áp dụng Miền Nam" }),
  ).toBeVisible();
  await dialog.getByRole("button", { name: "Đổi tên Miền Nam" }).click();
  await dialog.getByLabel("Tên mới").fill("HCM tháng 11");
  await dialog.getByRole("button", { name: "Lưu tên mới" }).click();
  await page.keyboard.press("Escape");
  await expect(trigger).toBeFocused();
  await page.goto("/sales");
  await trigger.click();
  await expect(dialog).toContainText("Chưa có bộ lọc đã lưu");
  await page.keyboard.press("Escape");
  await page.goto("/overview?search=Shared&page=3");
  await trigger.click();
  await expect(page).toHaveURL(/search=Shared/);
  await dialog.getByRole("button", { name: "Áp dụng HCM tháng 11" }).click();
  await expect(page).toHaveURL(/province_code=HCM/);
  await expect(page).not.toHaveURL(/search=Shared/);
  await expect(page).toHaveURL(/page=1/);
  await page.goBack();
  await expect(page).toHaveURL(/search=Shared/);
  await page.reload();
  await trigger.click();
  await dialog.getByRole("button", { name: "Xóa HCM tháng 11" }).click();
  await expect(dialog).toContainText("Chưa có bộ lọc đã lưu");
  await dialog.getByRole("button", { name: "Đặt lại mặc định" }).click();
  await expect(page).not.toHaveURL(/search=Shared/);
});

test("freshness center shows independent statuses and checks on explicit refresh only", async ({
  page,
}) => {
  await page.goto("/sales");
  const calls = { batch: 0 };
  page.on("request", (request) => {
    if (new URL(request.url()).pathname === "/api/freshness/batch")
      calls.batch++;
  });
  const trigger = page.getByRole("button", { name: "Độ mới dữ liệu" });
  await trigger.click();
  const center = page.getByRole("dialog", { name: "Độ mới dữ liệu" });
  await expect(
    center.getByRole("region", { name: "Batch Gold" }),
  ).toContainText("29/30 ngày đủ");
  await expect(
    center.getByRole("region", { name: "CDC · cửa sổ 15 phút" }),
  ).toContainText("Không khả dụng");
  await expect(center.getByRole("region", { name: "Insights" })).toContainText(
    "Đã công bố",
  );
  await expect(center).toContainText("2026-11-30");
  expect(calls.batch).toBe(1);
  await page.keyboard.press("Escape");
  await expect(trigger).toBeFocused();
  await trigger.click();
  expect(calls.batch).toBe(1);
  await center.getByRole("button", { name: "Kiểm tra lại" }).click();
  await expect.poll(() => calls.batch).toBe(2);
  await expect(
    center.getByRole("region", { name: "Batch Gold" }),
  ).toContainText("29/30 ngày đủ");
  for (const width of [360, 768, 1280, 1440]) {
    await page.setViewportSize({ width, height: 900 });
    expect(
      await center.evaluate((el) => el.scrollWidth <= el.clientWidth + 1),
    ).toBeTruthy();
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
    ).toBeTruthy();
  }
  await page.keyboard.press("Escape");
});

test("storage failure and expired preset are reported without changing the report", async ({
  page,
}) => {
  await page.goto("/sales");
  await expect(
    page.getByRole("button", { name: "CSV trang này" }),
  ).toBeEnabled();
  await page.evaluate(() => {
    localStorage.setItem(
      "mp-saved-filters-v1:batch:sales",
      JSON.stringify({
        version: 1,
        items: [
          {
            id: "stale",
            name: "Kỳ cũ",
            filters: {
              start: "2025-01-01",
              end: "2025-01-31",
              period_type: "M",
            },
          },
        ],
      }),
    );
  });
  await page
    .getByRole("button", { name: "Bộ lọc đã lưu", exact: true })
    .click();
  const dialog = page.getByRole("dialog", { name: "Bộ lọc đã lưu" });
  await dialog.getByRole("button", { name: "Áp dụng Kỳ cũ" }).click();
  await expect(dialog.getByRole("alert")).toContainText("Kỳ Gold đã lưu");
  await expect(page).not.toHaveURL(/2025/);
  await page.evaluate(() => {
    Storage.prototype.setItem = () => {
      throw new DOMException("blocked", "SecurityError");
    };
  });
  await dialog.getByLabel("Tên bộ lọc").fill("Không ghi được");
  await dialog.getByRole("button", { name: "Lưu bộ lọc hiện tại" }).click();
  await expect(dialog.getByRole("alert")).toContainText("không cho phép lưu");
  await expect(
    dialog.getByRole("button", { name: "Áp dụng Không ghi được" }),
  ).toHaveCount(0);
});

test("Insights saved filters and shared links restore the applied scope", async ({
  page,
}) => {
  await page.goto("/insights?view=alerts&merchant_id=M000001&severity=high");
  await expect(
    page.getByRole("button", { name: /Doanh thu giảm/ }),
  ).toBeVisible();
  await page
    .getByRole("button", { name: "Bộ lọc đã lưu", exact: true })
    .click();
  const dialog = page.getByRole("dialog", { name: "Bộ lọc đã lưu" });
  await dialog.getByLabel("Tên bộ lọc").fill("Review merchant");
  await dialog.getByRole("button", { name: "Lưu bộ lọc hiện tại" }).click();
  await expect(
    dialog.getByRole("button", { name: "Áp dụng Review merchant" }),
  ).toBeVisible();
  await page.keyboard.press("Escape");
  await page.goto("/insights?view=alerts&merchant_id=M000025");
  await page
    .getByRole("button", { name: "Bộ lọc đã lưu", exact: true })
    .click();
  await dialog.getByRole("button", { name: "Áp dụng Review merchant" }).click();
  await expect(page).toHaveURL(/merchant_id=M000001/);
  await expect(page).toHaveURL(/severity=high/);
  await page.goBack();
  await expect(page).toHaveURL(/merchant_id=M000025/);
  await page.reload();
  await expect(page.getByLabel("Mã merchant", { exact: true })).toHaveValue(
    "M000025",
  );
});

test("CDC saved filters keep their source scope and window through history", async ({
  page,
}) => {
  await page.goto("/overview?source=cdc&window_minutes=5");
  const trigger = page.getByRole("button", {
    name: "Bộ lọc đã lưu",
    exact: true,
  });
  await trigger.click();
  const dialog = page.getByRole("dialog", { name: "Bộ lọc đã lưu" });
  await dialog.getByLabel("Tên bộ lọc").fill("CDC 5 phút");
  await dialog.getByRole("button", { name: "Lưu bộ lọc hiện tại" }).click();
  await expect(
    dialog.getByRole("button", { name: "Áp dụng CDC 5 phút" }),
  ).toBeVisible();
  await dialog.getByRole("button", { name: "Đặt lại mặc định" }).click();
  await expect(page).toHaveURL(/window_minutes=15/);
  await trigger.click();
  await dialog.getByRole("button", { name: "Áp dụng CDC 5 phút" }).click();
  await expect(page).toHaveURL(/window_minutes=5/);
  await page.goBack();
  await expect(page).toHaveURL(/window_minutes=15/);
  await page.reload();
  await expect(page.getByLabel("Cửa sổ phân tích CDC")).toHaveValue("15");
  await page.getByLabel("Nguồn phân tích").selectOption("batch");
  await expect(page).not.toHaveURL(/source=cdc/);
  await trigger.click();
  await expect(dialog).toContainText("Chưa có bộ lọc đã lưu");
});
