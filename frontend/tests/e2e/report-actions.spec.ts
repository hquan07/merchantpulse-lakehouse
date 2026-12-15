import { test, expect } from "@playwright/test";

test("copy applied filters from the actions menu and dismiss confirmation after 3s", async ({
  page,
  context,
}) => {
  await context.grantPermissions(["clipboard-read", "clipboard-write"]);
  await page.goto(
    "/overview?start=2026-11-01&end=2026-11-30&province_code=HCM&page=2&sort=net_revenue_asc",
  );
  await expect(
    page.getByRole("button", { name: "CSV trang này" }),
  ).toBeEnabled();
  // A draft change is not included until Apply is pressed.
  await page
    .getByRole("combobox", { name: "Tỉnh / thành", exact: true })
    .selectOption("");
  await page.clock.install({ time: new Date("2026-12-15T12:00:00Z") });
  await page.clock.pauseAt(new Date("2026-12-15T12:00:01Z"));
  const trigger = page.getByRole("button", { name: "Thao tác", exact: true });
  await trigger.press("ArrowDown");
  const item = page.getByRole("menuitem", {
    name: "Sao chép liên kết bộ lọc",
    exact: true,
  });
  await expect(item).toBeFocused();
  await item.press("Enter");
  await expect(page.getByRole("menu")).not.toBeVisible();
  await expect(trigger).toBeFocused();
  const copied = await page.evaluate(() => navigator.clipboard.readText());
  const url = new URL(copied);
  expect(url.pathname).toBe("/overview");
  expect(url.searchParams.get("province_code")).toBe("HCM");
  expect(url.searchParams.get("page")).toBe("2");
  expect(url.searchParams.get("sort")).toBe("net_revenue_asc");
  expect(url.searchParams.get("end")).toBe("2026-11-30");
  const notice = page.getByRole("status").filter({ hasText: "Đã sao chép" });
  await expect(notice).toBeVisible();
  await page.clock.fastForward(2999);
  await expect(notice).toBeVisible();
  await page.clock.fastForward(1);
  await expect(notice).not.toBeVisible();
});

test("actions menu works on every tab and closes on Escape or outside click", async ({
  page,
  context,
}) => {
  await context.grantPermissions(["clipboard-read", "clipboard-write"]);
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
    const trigger = page.getByRole("button", { name: "Thao tác", exact: true });
    await trigger.click();
    await expect(page.getByRole("menuitem")).toHaveText(
      "Sao chép liên kết bộ lọc",
    );
    await page.keyboard.press("Escape");
    await expect(page.getByRole("menu")).not.toBeVisible();
    await expect(trigger).toBeFocused();
    await trigger.click();
    await page.getByRole("heading", { level: 1 }).click();
    await expect(page.getByRole("menu")).not.toBeVisible();
    await trigger.click();
    await page.getByRole("menuitem").click();
    await expect(page.getByText("Đã sao chép", { exact: true })).toBeVisible();
    expect(
      new URL(await page.evaluate(() => navigator.clipboard.readText()))
        .pathname,
    ).toBe(path);
  }
});

test("copy failure gives a short recovery message instead of success", async ({
  page,
}) => {
  await page.addInitScript(() =>
    Object.defineProperty(navigator, "clipboard", {
      configurable: true,
      value: {
        writeText: () =>
          Promise.reject(new DOMException("Denied", "NotAllowedError")),
      },
    }),
  );
  await page.goto("/overview");
  await expect(
    page.getByRole("button", { name: "CSV trang này" }),
  ).toBeEnabled();
  await page.clock.install({ time: new Date("2026-12-15T12:00:00Z") });
  await page.clock.pauseAt(new Date("2026-12-15T12:00:01Z"));
  await page.getByRole("button", { name: "Thao tác", exact: true }).click();
  await page.getByRole("menuitem").click();
  const notice = page
    .getByRole("status")
    .filter({ hasText: "Không thể sao chép" });
  await expect(notice).toBeVisible();
  await expect(
    page.getByText("Đã sao chép", { exact: true }),
  ).not.toBeVisible();
  await page.clock.fastForward(5000);
  await expect(notice).not.toBeVisible();
});

test("actions menu stays inside desktop, tablet and narrow viewports", async ({
  page,
}) => {
  for (const width of [1440, 768, 390, 320]) {
    await page.setViewportSize({ width, height: 900 });
    await page.goto("/overview");
    await expect(
      page.getByRole("button", { name: "CSV trang này" }),
    ).toBeEnabled();
    await page.getByRole("button", { name: "Thao tác", exact: true }).click();
    const box = (await page.getByRole("menu").boundingBox())!;
    expect(box.x).toBeGreaterThanOrEqual(0);
    expect(box.x + box.width).toBeLessThanOrEqual(width);
    await page.keyboard.press("Escape");
  }
});
