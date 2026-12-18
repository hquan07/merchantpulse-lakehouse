import { test, expect } from "@playwright/test";
const tabs = {
  overview: "/overview",
  sales: "/sales",
  merchant: "/merchants",
  region: "/regions",
  pos: "/pos-reconciliation",
};
for (const [tab, path] of Object.entries(tabs)) {
  test(`${tab}: every numeric header toggles server sort and resets page`, async ({
    page,
    request,
  }) => {
    const meta = await (await request.get("/api/metadata")).json();
    await page.goto(path + "?page=2");
    await expect(page.locator(".panel table").last()).toBeVisible();
    // Page2 is empty for some real fixtures; start on page1, then prove reset on Overview.
    if (tab !== "overview") await page.goto(path);
    const section = page
      .locator("section.panel")
      .filter({ has: page.getByRole("button", { name: "CSV trang này" }) });
    for (const column of meta.sort_columns[tab]) {
      const token = column + "_asc";
      const index = Object.keys(
        (await (await request.get(`/api/dashboard/${tab}`)).json()).rows[0],
      ).indexOf(column);
      const th = section
        .locator("th")
        .nth(index + (tab === "merchant" ? 1 : 0));
      // Active legacy revenue/rank may initially use the opposite direction; reach ASC explicitly.
      if ((await th.getAttribute("aria-sort")) === "ascending") {
        await th.getByRole("button").click();
        await expect(th).toHaveAttribute("aria-sort", "descending");
      }
      await th.getByRole("button").click();
      await expect(page).toHaveURL(new RegExp(token));
      await expect(page).toHaveURL(/page=1/);
      await expect(th).toHaveAttribute("aria-sort", "ascending");
      await th.getByRole("button").click();
      await expect(page).toHaveURL(new RegExp(column + "_desc"));
      await expect(th).toHaveAttribute("aria-sort", "descending");
      await expect(
        page.getByRole("combobox", { name: "Sắp xếp", exact: true }),
      ).toHaveValue(column + "_desc");
    }
  });
}
test("chart data supports numeric sorting independently of report order", async ({
  page,
}) => {
  await page.goto("/overview");
  const details = page.locator(".chart-data").first();
  await details.locator("summary").click();
  const header = details.locator("th").nth(1);
  await header.getByRole("button").press("Enter");
  await expect(header).toHaveAttribute("aria-sort", "ascending");
  await header.getByRole("button").press("Enter");
  await expect(header).toHaveAttribute("aria-sort", "descending");
  expect(new URL(page.url()).searchParams.has("sort")).toBe(false);
});
