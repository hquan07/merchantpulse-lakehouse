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
  await expect(
    page.getByRole("status", { name: "Chế độ truy cập" }),
  ).toHaveText("Vận hành");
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
  await expect(
    page.getByRole("status", { name: "Chế độ truy cập" }),
  ).toHaveText("Demo local");
});

test("viewer sees its mode across tabs and reads cases and rules without write controls", async ({
  page,
}) => {
  await page.route("**/api/auth/session", (route) =>
    route.fulfill({ json: { user: { name: "an", role: "viewer" } } }),
  );
  let writes = 0;
  const alert = {
    incident_id: "abc",
    merchant_id: "M000001",
    data_date: "2026-11-30",
    reason: "REVENUE_DROP",
    source: "ML",
    run_id: "runA",
  };
  const entry = {
    id: "abc",
    version: 1,
    owner: "Lan",
    actor: "minh",
    note: "Đối chiếu POS",
    reason: "",
    status: "acknowledged",
    previous: "new",
    at: "2026-12-27T01:00:00Z",
    alert,
  };
  await page.route("**/api/workflow/**", (route) => {
    if (route.request().method() === "POST") {
      writes++;
      return route.fulfill({
        status: 403,
        json: { error: "Cần quyền vận hành." },
      });
    }
    const url = new URL(route.request().url());
    return route.fulfill({
      json: url.pathname.endsWith("rules")
        ? {
            rows: [
              {
                id: "M000001/revenue",
                version: 1,
                threshold: "50000",
                unit: "VND",
                severity: "high",
                start: "2026-11-01",
                end: "2026-11-30",
                hits: [],
              },
            ],
          }
        : url.searchParams.has("id")
          ? { history: [entry] }
          : { rows: [entry] },
    });
  });
  for (const path of [
    "/overview",
    "/sales",
    "/merchants",
    "/regions",
    "/pos-reconciliation",
    "/insights?view=alerts",
  ]) {
    await page.goto(path);
    await expect(
      page.getByRole("status", { name: "Chế độ truy cập" }),
    ).toHaveText("Chỉ xem");
  }
  const queue = page.locator(".case-queue");
  await queue.locator(":scope > summary").click();
  await queue.getByRole("button", { name: "Xem hồ sơ", exact: true }).click();
  const dialog = page.getByRole("dialog", { name: "Điều tra cảnh báo" });
  await expect(dialog.getByLabel("Người phụ trách")).toHaveValue("Lan");
  await expect(dialog.getByLabel("Người phụ trách")).toHaveAttribute(
    "readonly",
    "",
  );
  await expect(dialog.getByLabel("Ghi chú")).toHaveValue("Đối chiếu POS");
  await expect(dialog.getByLabel("Ghi chú")).toHaveAttribute("readonly", "");
  await expect(
    dialog.getByRole("combobox", { name: "Trạng thái", exact: true }),
  ).toBeDisabled();
  await expect(
    dialog.getByRole("button", { name: /Lưu xử lý|Nhận xử lý/ }),
  ).toHaveCount(0);
  await expect(dialog.locator(".case-journal")).toContainText("minh");
  // Enter on a read-only field must not submit the surrounding form.
  await dialog.getByLabel("Người phụ trách").press("Enter");
  await dialog.getByRole("button", { name: "Tải lại hồ sơ" }).click();
  await expect(dialog.getByLabel("Ghi chú")).toBeEnabled();
  await page.keyboard.press("Escape");
  const rules = queue.locator(".case-thresholds");
  await rules.locator("summary").click();
  await expect(rules).toContainText("50000 VND");
  await expect(rules.getByRole("button")).toHaveCount(0);
  await expect(rules).toContainText("Cần quyền vận hành");
  expect(writes).toBe(0);
});

test("operator can preview and save KPI thresholds", async ({ page }) => {
  const rule = {
    id: "M000001/revenue",
    metric: "revenue",
    threshold: "50000",
    unit: "VND",
    severity: "high",
    start: "2026-11-01",
    end: "2026-11-30",
    hits: [],
    observed: 30,
    missing: 0,
    preview: "approved-preview",
  };
  let saves = 0;
  await page.route("**/api/workflow/preview", (route) =>
    route.fulfill({ json: rule }),
  );
  await page.route("**/api/workflow/rules", (route) => {
    if (route.request().method() !== "POST")
      return route.fulfill({ json: { rows: [] } });
    const body = route.request().postDataJSON();
    expect(body.preview).toBe(rule.preview);
    expect(body.request_id).toBeTruthy();
    expect(body.version).toBe(0);
    saves++;
    return route.fulfill({ json: { ...rule, version: 1, created: 0 } });
  });
  await page.goto("/insights?view=alerts");
  await expect(
    page.getByRole("status", { name: "Chế độ truy cập" }),
  ).toHaveText("Vận hành");
  await page.locator(".case-queue > summary").click();
  const rules = page.locator(".case-thresholds");
  await rules.locator("summary").click();
  await rules.locator("input[name=merchant_id]").fill("M000001");
  await rules.locator("input[name=threshold]").fill("50000");
  await rules.getByRole("button", { name: "Xem trước tác động" }).click();
  await rules.getByRole("button", { name: "Lưu và đánh giá" }).click();
  await expect(rules).toContainText("Đã lưu phiên bản 1");
  expect(saves).toBe(1);
});
