import { expect, test } from "@playwright/test";

test("operators see incomplete coverage, rejected exports and stale insights", async ({
  page,
}) => {
  const downloads: string[] = [];
  page.on("download", (file) => downloads.push(file.suggestedFilename()));
  const message = "Gold vừa cập nhật trong khi xuất, vui lòng thử lại";
  await page.route("**/api/dashboard/overview/export**", (route) =>
    route.fulfill({ status: 503, json: { error: message } }),
  );
  await page.goto("/overview");
  const freshness = page.getByRole("button", { name: "Độ mới dữ liệu" });
  await expect(freshness).toBeVisible();
  let start = performance.now();
  await freshness.click();
  await expect(page.getByRole("dialog")).toContainText(
    "Thiếu coverage hoặc snapshot",
  );
  const partial = performance.now() - start;
  await page.keyboard.press("Escape");
  const csv = page.getByRole("button", { name: "CSV toàn bộ bộ lọc" });
  await expect(csv).toBeEnabled();
  start = performance.now();
  await csv.click();
  await expect(page.getByText(message)).toBeVisible();
  const rejected = performance.now() - start;
  await page.route("**/api/insights/**", async (route) => {
    const response = await route.fetch();
    await route.fulfill({
      response,
      json: { ...(await response.json()), status: "stale" },
    });
  });
  start = performance.now();
  await page.goto("/insights?view=alerts");
  await expect(
    page.getByText("Đầu vào đã thay đổi. Kết quả này cần được tính lại."),
  ).toBeVisible();
  expect(downloads).toEqual([]);
  // Every assertion is done; a mocked request still in flight must not fail the test while the page closes.
  await page.unrouteAll({ behavior: "ignoreErrors" });
  console.log(
    JSON.stringify({ partial, rejected, stale: performance.now() - start }),
  );
});
