import { test, expect } from "@playwright/test";

const screens = [
  ["/overview", 6],
  ["/sales", 6],
  ["/merchants", 2],
  ["/regions", 3],
  ["/pos-reconciliation", 7],
  ["/merchants/M000001", 12],
] as const;
for (const width of [1440, 768, 390]) {
  test(`all 36 KPI details are centered and usable at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    for (const [path, count] of screens) {
      await page.goto(path);
      if (path.includes("/merchants/"))
        await page.locator(".profile-more summary").click();
      if (path === "/pos-reconciliation")
        await page.locator(".supplemental-metrics summary").click();
      const cards = page.locator(".metric-card");
      await expect(cards).toHaveCount(count, { timeout: 90000 });
      for (let i = 0; i < count; i++) {
        const card = cards.nth(i);
        const value = await card.locator("strong").innerText();
        const url = page.url();
        await card.click();
        const dialog = page.getByRole("dialog");
        await expect(dialog).toBeVisible();
        await expect(dialog.locator(".dialog-value")).toContainText(value);
        await expect(dialog).not.toContainText(
          "Chỉ số theo phạm vi dữ liệu đã công bố.",
        );
        expect(page.url()).toBe(url);
        const box = (await dialog.boundingBox())!;
        expect(Math.abs(box.x + box.width / 2 - width / 2)).toBeLessThanOrEqual(
          1,
        );
        expect(Math.abs(box.y + box.height / 2 - 450)).toBeLessThanOrEqual(1);
        expect(box.x).toBeGreaterThanOrEqual(15);
        expect(box.y).toBeGreaterThanOrEqual(15);
        expect(box.height).toBeLessThanOrEqual(870);
        await page.keyboard.press("Escape");
        await expect(dialog).not.toBeVisible();
        await expect(card).toBeFocused();
      }
    }
  });
}
test("dialog padding, backdrop, keyboard and POS action", async ({ page }) => {
  await page.goto("/overview");
  const card = page.locator(".metric-card").first();
  await card.click();
  const dialog = page.getByRole("dialog");
  await expect(dialog).toBeVisible();
  const rect = (await dialog.boundingBox())!;
  await page.mouse.click(rect.x + 4, rect.y + 4);
  await expect(dialog).toBeVisible();
  await page.keyboard.press("Tab");
  await expect(
    dialog.getByRole("button", { name: "Đóng chi tiết" }),
  ).toBeFocused();
  await page.mouse.click(4, 4);
  await expect(dialog).not.toBeVisible();
  await expect(card).toBeFocused();
  await card.press("Enter");
  await dialog.getByRole("button", { name: "Đóng chi tiết" }).click();
  await expect(card).toBeFocused();
  await page.goto("/pos-reconciliation");
  await page
    .locator(".metric-card")
    .filter({ has: page.getByText("GD sai lệch", { exact: true }) })
    .click();
  await expect(dialog).toBeVisible();
  await dialog.getByRole("button", { name: "Xem nhóm sai lệch" }).click();
  await expect(dialog).not.toBeVisible();
  await expect(page).toHaveURL(/recon_status=EXCEPTIONS/);
  await expect(
    page.getByRole("button", { name: "CSV trang này" }),
  ).toBeEnabled();
});
