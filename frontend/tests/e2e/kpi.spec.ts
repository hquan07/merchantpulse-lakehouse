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

test("KPI rows fill their grid and align labels, numbers and actions", async ({
  page,
}) => {
  test.setTimeout(90000);
  for (const [path, count] of screens) {
    await page.goto(path);
    if (path.includes("/merchants/"))
      await page.locator(".profile-more summary").click();
    await expect(page.locator(".metric-card:visible")).toHaveCount(count);
    for (const width of [1920, 1440, 1024, 768, 390, 360]) {
      await page.setViewportSize({ width, height: 900 });
      for (const grid of await page.locator(".metric-grid:visible").all()) {
        const rows = await grid.evaluate((el) => {
          const bounds = el.getBoundingClientRect();
          const lines = new Map<
            number,
            {
              left: number;
              right: number;
              height: number;
              label: number;
              bottom: number;
              action: number;
              wrapped: boolean;
              metric: string | undefined;
            }[]
          >();
          for (const card of el.querySelectorAll<HTMLButtonElement>(
            ".metric-card",
          )) {
            const box = card.getBoundingClientRect();
            const strong = card.querySelector("strong")!;
            const line = lines.get(box.top) ?? [];
            line.push({
              left: box.left - bounds.left,
              right: bounds.right - box.right,
              height: box.height,
              label: card
                .querySelector(".metric-label")!
                .getBoundingClientRect().top,
              bottom: strong.getBoundingClientRect().bottom,
              action: card
                .querySelector(".metric-action")!
                .getBoundingClientRect().top,
              wrapped:
                strong.getBoundingClientRect().height >
                parseFloat(getComputedStyle(strong).lineHeight) + 1,
              metric: card.dataset.metric,
            });
            lines.set(box.top, line);
          }
          return [...lines.values()];
        });
        const context = path + " @ " + width;
        if (path === "/pos-reconciliation") {
          expect(
            rows.map((row) => row.length),
            context,
          ).toEqual(
            width >= 1440
              ? [3, 4]
              : width >= 768
                ? [3, 2, 2]
                : width >= 390
                  ? [1, 2, 2, 2]
                  : [1, 1, 1, 1, 1, 1, 1],
          );
          expect(rows.flat().map((c) => c.metric)).toEqual([
            "recon_match_rate",
            "txn_count",
            "exception_count",
            "core_amount",
            "switch_amount",
            "diff_amount",
            "absolute_group_diff",
          ]);
        }
        for (const row of rows) {
          expect(Math.abs(row[0].left), context).toBeLessThan(1);
          expect(Math.abs(row.at(-1)!.right), context).toBeLessThan(1);
          for (const card of row) {
            expect(card.wrapped, context + " " + card.metric).toBe(false);
            for (const key of ["height", "label", "action"] as const)
              expect(
                Math.abs(card[key] - row[0][key]),
                context + " " + key,
              ).toBeLessThanOrEqual(1);
            // The lower edge of the line box varies slightly with the fitted font size.
            expect(
              Math.abs(card.bottom - row[0].bottom),
              context,
            ).toBeLessThanOrEqual(4);
          }
        }
      }
    }
  }
});
test("mobile table identifiers stay on one line and numeric cells align with their headers", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 900 });
  for (const [path] of screens.slice(0, 5)) {
    await page.goto(path);
    const table = page
      .locator("section.panel")
      .filter({ has: page.locator(".column-picker") })
      .locator("table");
    await expect(table).toBeVisible();
    const layout = await table.evaluate((el) => {
      const row = el.querySelector("tbody tr")!;
      const header = el.querySelector("thead tr")!;
      return {
        height: row.getBoundingClientRect().height,
        numeric: [...row.querySelectorAll("td.numeric")].map((td) => {
          const th = header.children[(td as HTMLTableCellElement).cellIndex];
          return [
            getComputedStyle(th).textAlign,
            getComputedStyle(td).textAlign,
          ];
        }),
      };
    });
    expect(layout.height, path).toBeLessThan(66);
    expect(layout.numeric.length, path).toBeGreaterThan(0);
    for (const pair of layout.numeric) expect(pair).toEqual(["right", "right"]);
    const heading = page.locator(".chart-panel-heading h2").first();
    const offset = await heading.evaluate((h) => {
      const container = h.closest(".panel")!.getBoundingClientRect();
      const title = h.getBoundingClientRect();
      return (title.left + title.right - container.left - container.right) / 2;
    });
    expect(Math.abs(offset), path).toBeLessThan(1);
  }
});
