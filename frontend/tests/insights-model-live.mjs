import { chromium } from "@playwright/test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";

const origin = process.env.INSIGHTS_BASE_URL || "http://127.0.0.1:8097";
const browser = await chromium.launch({ headless: true });
try {
  const page = await browser.newPage({
    viewport: { width: 1440, height: 1000 },
  });
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.goto(`${origin}/insights?view=evaluation`);
  const section = page.getByLabel("Đánh giá ML và Deep Learning", {
    exact: true,
  });
  await section.waitFor({ timeout: 60000 });
  await page
    .getByText("Chi tiết thí nghiệm Autoencoder", { exact: true })
    .click();
  const nav = page.getByRole("navigation", { name: "Chế độ phân tích" });
  assert.equal(
    await nav.locator('a[aria-current="page"]').innerText(),
    "Đánh giá model\nML / DL",
  );
  const desktopTabs = await nav
    .locator("a")
    .evaluateAll((links) =>
      links.map((link) => link.getBoundingClientRect().top),
    );
  assert.ok(desktopTabs.every((y) => y === desktopTabs[0]));
  assert.equal(
    await section
      .locator("div.recharts-wrapper > svg.recharts-surface")
      .count(),
    3,
  );
  assert.equal(
    await page
      .getByRole("heading", { name: "Bộ lọc insight", exact: true })
      .count(),
    0,
  );
  const metadata = await (
    await page.request.get(`${origin}/api/insights/metadata`)
  ).json();
  const response = await page.request.get(
    `${origin}/api/insights/evaluation?run_id=${metadata.run_id}`,
  );
  assert.equal(response.status(), 200);
  const report = await response.json();
  assert.equal(report.run_id, metadata.run_id);
  const unknown = await (
    await page.request.get(
      `${origin}/api/insights/evaluation?run_id=missing-run`,
    )
  ).json();
  assert.equal(unknown.status, "unavailable");
  const comparison = section.getByRole("group", {
    name: "Hiệu quả theo kịch bản bất thường",
    exact: true,
  });
  const exportRows = async (widget) => {
    const menu = widget.locator(".chart-download");
    if (!(await menu.evaluate((el) => el.open)))
      await menu.locator("summary").click();
    const downloadEvent = page.waitForEvent("download");
    await widget.getByRole("button", { name: "Tải CSV", exact: true }).click();
    const file = await downloadEvent;
    return fs.readFile(await file.path(), "utf8");
  };
  const checkScenario = async (suite) => {
    const csv = await exportRows(comparison);
    for (const [name, scenario] of Object.entries(suite.results)) {
      const values = ["baseline", "isolation_forest", "autoencoder"].map(
        (m) => scenario.methods[m].precision_at_k * 100,
      );
      assert.ok(csv.includes([name, ...values].map((v) => `"${v}"`).join(",")));
    }
  };
  await checkScenario(report.evaluation.scenario_holdout);
  await page
    .getByLabel("Tập đánh giá", { exact: true })
    .selectOption("validation");
  await checkScenario(report.evaluation.scenario_validation);
  await page
    .getByLabel("Chỉ số đánh giá", { exact: true })
    .selectOption("recall_at_k");
  const recallCsv = await exportRows(comparison);
  const first = Object.values(report.evaluation.scenario_validation.results)[0];
  assert.ok(
    recallCsv.includes(`"${first.methods.autoencoder.recall_at_k * 100}"`),
  );
  const loss = section.getByRole("group", {
    name: "Lỗi tái tạo trên validation theo epoch",
    exact: true,
  });
  const lossCsv = await exportRows(loss);
  assert.equal(
    lossCsv.trim().split(/\r?\n/).length - 1,
    report.evaluation.deep_learning.validation_curve.length,
  );
  await loss
    .getByRole("button", { name: "Thu phóng vào", exact: true })
    .click();
  await loss
    .getByRole("button", { name: "Khôi phục vùng xem", exact: true })
    .click();
  await section.screenshot({ path: "/tmp/insights-model-desktop.png" });
  await loss.screenshot({ path: "/tmp/insights-dl-loss.png" });
  const forecastLink = nav.getByRole("link", { name: "Dự báo", exact: true });
  await forecastLink.focus();
  await page.keyboard.press("Enter");
  await page
    .getByLabel("Chuỗi dự báo", { exact: true })
    .waitFor({ timeout: 60000 });
  await page.goBack();
  await section.waitFor({ timeout: 60000 });
  await page.reload();
  await section.waitFor({ timeout: 60000 });
  await page.setViewportSize({ width: 390, height: 844 });
  const mobileTabs = await nav
    .locator("a")
    .evaluateAll((links) =>
      links.map((link) => link.getBoundingClientRect().top),
    );
  assert.equal(mobileTabs[0], mobileTabs[1]);
  assert.equal(mobileTabs[2], mobileTabs[3]);
  assert.ok(mobileTabs[2] > mobileTabs[0]);
  assert.equal(
    await page.evaluate(
      () => document.documentElement.scrollWidth > innerWidth,
    ),
    false,
  );
  await page.screenshot({
    path: "/tmp/insights-model-mobile.png",
    fullPage: true,
  });
  await page.route("**/api/insights/evaluation?**", (route) =>
    route.fulfill({
      json: {
        status: "historical",
        run_id: "legacy",
        evaluation: {},
      },
    }),
  );
  await page
    .getByRole("button", { name: "Tải lại insight", exact: true })
    .click();
  await page
    .getByRole("heading", { name: "Chưa có đánh giá model", exact: true })
    .waitFor();
  assert.equal(
    await page
      .locator(".model-evaluation div.recharts-wrapper > svg.recharts-surface")
      .count(),
    0,
  );
  assert.deepEqual(errors, []);
  console.log(
    JSON.stringify(
      {
        runId: report.run_id,
        charts: 3,
        scenarioCsvMatchesPublishedRun: true,
        validationAndHoldout: true,
        recall: true,
        lossEpochs: report.evaluation.deep_learning.epochs,
        directLinkReloadAndBack: true,
        mobileOverflow: false,
        legacyState: true,
        errors,
      },
      null,
      2,
    ),
  );
} finally {
  await browser.close();
}
