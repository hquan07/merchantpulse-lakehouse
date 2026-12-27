import { expect, test } from "@playwright/test";

const operator = { name: "minh", role: "operator" };

test("login form guards the workspace, reports a refusal and opens the page", async ({
  page,
}) => {
  let business = 0;
  page.on("request", (request) => {
    if (/\/api\/(dashboard|metadata|freshness)/.test(request.url()))
      business += 1;
  });
  await page.route("**/api/auth/session", (route) =>
    route.fulfill({ json: { user: null } }),
  );
  await page.route("**/api/auth/login", async (route) => {
    const { password } = route.request().postDataJSON();
    await (password === "right password"
      ? route.fulfill({ json: { user: operator } })
      : route.fulfill({
          status: 401,
          json: { error: "Sai tên đăng nhập hoặc mật khẩu." },
        }));
  });
  await page.goto("/overview");
  await page.getByLabel("Tên đăng nhập").fill("minh");
  await page.getByLabel("Mật khẩu", { exact: true }).fill("wrong");
  await page.getByRole("button", { name: "Đăng nhập" }).click();
  await expect(page.getByRole("alert").first()).toContainText("Sai tên");
  expect(business).toBe(0);
  await page.getByLabel("Mật khẩu", { exact: true }).fill("right password");
  await page.getByRole("button", { name: "Đăng nhập" }).click();
  await expect(page.getByText("minh · Vận hành")).toBeVisible();
  await expect(page.getByRole("heading", { level: 1 })).toBeVisible();
});

test("an expired session returns to the login form", async ({ page }) => {
  await page.goto("/overview");
  await expect(page.getByText("lan · Vận hành")).toBeVisible();
  // Let the first screen finish, so the request that meets the expired session is the one made by the click.
  await page.waitForLoadState("networkidle");
  await page.route("**/api/dashboard/**", (route) =>
    route.fulfill({ status: 401, json: { error: "Cần đăng nhập." } }),
  );
  await page.getByRole("link", { name: "Doanh thu" }).first().click();
  await expect(page.getByLabel("Mật khẩu", { exact: true })).toBeVisible();
});

test("the demo opens without a login form or an account menu", async ({
  page,
}) => {
  await page.route("**/api/auth/session", (route) =>
    route.fulfill({
      json: { user: { name: "demo", role: "operator", demo: true } },
    }),
  );
  await page.goto("/overview");
  await expect(page.getByRole("heading", { level: 1 })).toBeVisible();
  await expect(page.getByLabel("Mật khẩu", { exact: true })).toHaveCount(0);
  await expect(page.getByRole("button", { name: "Đăng xuất" })).toHaveCount(0);
});
