import { test, expect } from "@playwright/test";
import { readFile } from "node:fs/promises";

test("revenue and net revenue have contrasting stable colors and stroke patterns", async ({
  page,
}) => {
  await page.goto("/overview");
  await expect(
    page.getByRole("button", { name: "CSV trang này" }),
  ).toBeEnabled();
  const revenue = page.locator(".chart-series-revenue .recharts-line-curve");
  const net = page.locator(".chart-series-net_revenue .recharts-line-curve");
  await expect(revenue).toHaveAttribute("stroke", "#22d3ee");
  await expect(net).toHaveAttribute("stroke", "#fbbf24");
  await expect(net).toHaveAttribute("stroke-dasharray", "6 4");
  await page.goto("/sales");
  await page
    .locator(".metric-card")
    .filter({
      has: page
        .locator(".metric-label")
        .getByText("Doanh thu ròng", { exact: true }),
    })
    .click();
  await page.keyboard.press("Escape");
  await page
    .getByLabel("Chỉ số biểu đồ", { exact: true })
    .selectOption("net_revenue");
  await expect(
    page.locator(".chart-series-net_revenue .recharts-line-curve"),
  ).toHaveAttribute("stroke", "#fbbf24");
});

test("zoom, axis scale, expanded view and reset only affect the chart view", async ({
  page,
}) => {
  await page.goto("/overview");
  await expect(
    page.getByRole("button", { name: "CSV trang này" }),
  ).toBeEnabled();
  const widget = page.locator(".chart-widget").first();
  const url = page.url();
  await widget.getByRole("button", { name: "Tùy chỉnh biểu đồ" }).click();
  await widget
    .getByRole("button", { name: "Thu phóng vào", exact: true })
    .click();
  await expect(widget.locator(".chart-window-label")).toHaveText(
    "Đang xem 3–6 / 7",
  );
  await widget
    .getByRole("combobox", { name: "Thang trục Y" })
    .selectOption("auto");
  expect(page.url()).toBe(url);
  await widget.getByRole("button", { name: "Phóng to biểu đồ" }).click();
  const modal = page.getByRole("dialog");
  await expect(modal).toBeVisible();
  await expect(modal.locator(".chart-window-label")).toHaveText(
    "Đang xem 3–6 / 7",
  );
  await expect(
    modal.getByRole("combobox", { name: "Thang trục Y" }),
  ).toHaveValue("auto");
  await page.keyboard.press("Escape");
  await expect(modal).not.toBeVisible();
  await expect(
    page.getByRole("button", { name: "Phóng to biểu đồ" }),
  ).toBeFocused();
  await widget.getByRole("button", { name: "Khôi phục vùng xem" }).click();
  await expect(widget.locator(".chart-window-label")).toHaveText(
    "Đang xem 1–7 / 7",
  );
  await expect(
    widget.getByRole("combobox", { name: "Thang trục Y" }),
  ).toHaveValue("zero");
  if (!(await widget.getByRole("slider", { name: "Điểm bắt đầu" }).isVisible()))
    await widget.getByRole("button", { name: "Tùy chỉnh biểu đồ" }).click();
  await widget.getByRole("slider", { name: "Điểm bắt đầu" }).focus();
  await page.keyboard.press("ArrowRight");
  await expect(widget.locator(".chart-window-label")).toHaveText(
    "Đang xem 2–7 / 7",
  );
  expect(page.url()).toBe(url);
});

test("download PNG SVG and CSV for every chart, including POS trend", async ({
  page,
}) => {
  test.setTimeout(90000);
  const errors: string[] = [];
  page.on("pageerror", (error) => errors.push(error.message));
  for (const path of [
    "/overview",
    "/sales",
    "/merchants",
    "/regions",
    "/pos-reconciliation",
  ]) {
    await page.goto(path);
    await expect(
      page.getByRole("button", { name: "CSV trang này" }),
    ).toBeEnabled();
    const widgets = page.locator(".chart-widget");
    for (let i = 0; i < (await widgets.count()); i++) {
      const widget = widgets.nth(i);
      await widget.locator(".chart-download summary").click();
      for (const kind of ["SVG", "PNG", "CSV"]) {
        const pending = page.waitForEvent("download");
        await widget
          .getByRole("button", { name: `Tải ${kind}`, exact: true })
          .click();
        const download = await pending;
        expect(download.suggestedFilename()).toMatch(
          new RegExp("\\." + kind.toLowerCase() + "$"),
        );
        const file = (await download.path())!;
        const content = await readFile(file);
        if (kind === "PNG") {
          expect(content.subarray(0, 8).toString("hex")).toBe(
            "89504e470d0a1a0a",
          );
          expect(content.readUInt32BE(16)).toBeGreaterThanOrEqual(1600);
          expect(content.readUInt32BE(20)).toBeLessThan(
            content.readUInt32BE(16),
          );
        }
        if (kind === "SVG") {
          expect(content.toString()).toContain("<svg");
          expect(content.toString()).toContain("Vùng xem");
          expect(content.toString()).toContain("2026-11");
          expect(content.toString()).not.toContain("foreignObject");
          // Recharts legend icons are also SVG surfaces; export must capture the plot.
          expect(content.toString()).toContain("recharts-cartesian-grid");
          expect(content.toString()).toContain("recharts-xAxis");
        }
        if (kind === "CSV") expect(content.toString()).toContain("\r\n");
        await expect(widget.getByRole("alert")).not.toBeVisible();
      }
    }
  }
  expect(errors).toEqual([]);
});

test("zoomed CSV preserves raw values and choosing a visible day uses the correct record", async ({
  page,
}) => {
  await page.goto("/overview");
  await expect(
    page.getByRole("button", { name: "CSV trang này" }),
  ).toBeEnabled();
  const widget = page.locator(".chart-widget").first();
  await widget
    .getByRole("button", { name: "Thu phóng vào", exact: true })
    .click();
  await widget.locator(".chart-download summary").click();
  const pending = page.waitForEvent("download");
  await widget.getByRole("button", { name: "Tải CSV", exact: true }).click();
  const csv = await readFile((await (await pending).path())!, "utf8");
  expect(csv).toContain("12345000.25");
  expect(csv).not.toContain("2026-11-01");
  expect(csv).toContain("2026-11-03");
  expect(csv).toContain("2026-11-06");
  await widget.locator(".chart-data summary").click();
  await widget.getByRole("button", { name: "2026-11-03", exact: true }).click();
  await expect(page).toHaveURL(/start=2026-11-03/);
  await expect(page).toHaveURL(/end=2026-11-03/);
});

test("chart toolbar and expanded view fit narrow screens", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto("/overview");
  await expect(
    page.getByRole("button", { name: "CSV trang này" }),
  ).toBeEnabled();
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true);
  await page.getByRole("button", { name: "Phóng to biểu đồ" }).click();
  const modal = page.getByRole("dialog");
  await expect(modal).toBeVisible();
  const box = (await modal.boundingBox())!;
  expect(box.x).toBeGreaterThanOrEqual(15);
  expect(box.x + box.width).toBeLessThanOrEqual(375);
  expect(await modal.evaluate((e) => e.scrollWidth <= e.clientWidth)).toBe(
    true,
  );
  await modal.getByRole("button", { name: "Thu nhỏ biểu đồ" }).click();
  await expect(modal).not.toBeVisible();
});

test("a single-point window exports from the expanded plot and resets for a new filter", async ({
  page,
}) => {
  await page.goto("/overview");
  await expect(
    page.getByRole("button", { name: "CSV trang này" }),
  ).toBeEnabled();
  const widget = page.locator(".chart-widget").first();
  if (!(await widget.getByRole("slider", { name: "Điểm bắt đầu" }).isVisible()))
    await widget.getByRole("button", { name: "Tùy chỉnh biểu đồ" }).click();
  await widget.getByRole("slider", { name: "Điểm bắt đầu" }).focus();
  await page.keyboard.press("End");
  await expect(widget.locator(".chart-window-label")).toHaveText(
    "Đang xem 7–7 / 7",
  );
  await expect(widget.locator(".recharts-line-dot")).toHaveCount(2);
  await widget.getByRole("button", { name: "Phóng to biểu đồ" }).click();
  await page.getByRole("dialog").locator(".chart-download summary").click();
  const pending = page.waitForEvent("download");
  await page
    .getByRole("dialog")
    .getByRole("button", { name: "Tải SVG", exact: true })
    .click();
  const svg = await readFile((await (await pending).path())!, "utf8");
  expect(svg).toContain("recharts-line-dots");
  expect(svg).toContain("Ngày giao dịch: 2026-11-07 → 2026-11-07");
  await page.keyboard.press("Escape");
  await page.locator(".advanced-switch summary").click();
  await page
    .getByRole("textbox", { name: "Mã merchant", exact: true })
    .fill("M000001");
  await page.getByRole("button", { name: "Áp dụng bộ lọc" }).click();
  await expect(widget.locator(".chart-window-label")).toHaveText(
    "Đang xem 1–7 / 7",
  );
  await page.goto("/overview?merchant_id=EMPTY");
  const empty = page.locator(".chart-widget").first();
  await empty.locator(".chart-download summary").click();
  for (const kind of ["PNG", "SVG", "CSV"])
    await expect(
      empty.getByRole("button", { name: "Tải " + kind, exact: true }),
    ).toBeDisabled();
});
