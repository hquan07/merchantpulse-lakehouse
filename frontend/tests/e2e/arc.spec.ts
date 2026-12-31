import { test, expect } from "@playwright/test";

test("comparison supports keyboard navigation without changing the report", async ({
  page,
}) => {
  await page.goto("/overview");
  const group = page.getByRole("group", { name: "Đối chiếu", exact: true });
  const current = group.getByRole("button", { name: "Trong kỳ" });
  const previous = group.getByRole("button", { name: "So kỳ trước" });
  await expect(current).toHaveAttribute("aria-pressed", "true");
  const url = page.url();
  await current.press("ArrowRight");
  await expect(previous).toBeFocused();
  await expect(previous).toHaveAttribute("aria-pressed", "true");
  await expect(
    page.locator(".chart-panel .recharts-legend-wrapper"),
  ).toContainText("Doanh thu kỳ trước");
  await previous.press("Home");
  await expect(current).toBeFocused();
  await expect(current).toHaveAttribute("aria-pressed", "true");
  expect(page.url()).toBe(url);
});
test("daily trends skip absent metrics and gaps", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  await page.goto("/overview");
  const trends = page.locator(".metrics-overview .metric-trend");
  await expect(trends).toHaveCount(2);
  await expect(trends.first()).toBeVisible();
  await page.route("**/api/dashboard/overview**", async (route) => {
    const response = await route.fetch();
    const json = await response.json();
    json.chart.splice(1, 1);
    await route.fulfill({ response, json });
  });
  await page.reload();
  await expect(page.locator(".metrics-overview .metric-card")).toHaveCount(6);
  await expect(trends).toHaveCount(0);
});
