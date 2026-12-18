import { test, expect } from "@playwright/test";

test("chart headings follow the plotted metric using explicit chart metric controls", async ({
  page,
}) => {
  for (const path of ["/overview", "/sales"]) {
    await page.goto(path);
    await expect(
      page.getByRole("button", { name: "CSV trang này" }),
    ).toBeEnabled();
    const metrics =
      path === "/overview"
        ? [
            [
              "GD thành công",
              "Diễn biến giao dịch thành công",
              "GD thành công",
            ],
            ["Doanh thu", "Diễn biến doanh thu", "Doanh thu"],
          ]
        : [
            ["Doanh thu ròng", "Diễn biến doanh thu ròng", "Doanh thu ròng"],
            ["Doanh thu", "Diễn biến doanh thu", "Doanh thu"],
          ];
    for (const [label, title, legend] of metrics) {
      await page
        .locator(".metric-card")
        .filter({
          has: page.locator(".metric-label").getByText(label, { exact: true }),
        })
        .click();
      await page
        .getByRole("dialog")
        .getByRole("button", { name: "Đóng chi tiết" })
        .click();
      await page
        .getByLabel("Chỉ số biểu đồ", { exact: true })
        .selectOption(
          label === "GD thành công"
            ? "txn_count"
            : label === "Doanh thu ròng"
              ? "net_revenue"
              : "revenue",
        );
      await expect(page.locator(".chart-panel h2")).toHaveText(title);
      await expect(
        page.locator(".chart-panel .recharts-legend-wrapper"),
      ).toHaveText(legend);
    }
  }
});

test("ticket card and dialog use rounded display but retain the original value", async ({
  page,
}) => {
  for (const [path, label, display, raw] of [
    ["/sales", "Ticket TB", "369.893,22", "369.893,224994"],
    ["/merchants/M000001", "Ticket TB 30 ngày", "12.345,24", "12.345,235"],
  ]) {
    await page.goto(path);
    const card = page.locator(".metric-card").filter({
      has: page.locator(".metric-label").getByText(label, { exact: true }),
    });
    await expect(card.locator("strong")).toHaveText(display);
    await expect(card.locator("strong")).toHaveAttribute("title", raw);
    await card.click();
    await expect(page.getByRole("dialog").locator(".dialog-value")).toHaveText(
      display + " VND",
    );
    await expect(page.getByRole("dialog")).toContainText(
      "Giá trị chưa làm tròn: " + raw + " VND",
    );
    await page.keyboard.press("Escape");
  }
});

test("missing comparison cells are neutral; actual changes keep their sign colors", async ({
  page,
}) => {
  await page.goto("/merchants?start=2026-10-01&end=2026-10-31&period_type=M");
  await expect(
    page.getByRole("button", { name: "CSV trang này" }),
  ).toBeEnabled();
  const cells = page.getByRole("cell", { name: "—", exact: true });
  expect(await cells.count()).toBeGreaterThan(0);
  for (const cell of await cells.all())
    await expect(cell).not.toHaveClass(/positive|negative/);
  await page.goto("/sales");
  await expect(
    page.getByRole("button", { name: "CSV trang này" }),
  ).toBeEnabled();
  const missing = page.getByRole("cell", { name: "—", exact: true });
  for (const cell of await missing.all())
    await expect(cell).not.toHaveClass(/positive|negative/);
});
