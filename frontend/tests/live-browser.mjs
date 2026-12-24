// Live scripts talk to a real Flask, which requires a login. Reports use the read-only service token.
import { chromium } from "@playwright/test";

export async function launch(options) {
  const token = process.env.MP_DASHBOARD_SERVICE_TOKEN;
  if (!token)
    throw Error("Set MP_DASHBOARD_SERVICE_TOKEN to the value Flask uses");
  const browser = await chromium.launch(options);
  const newPage = browser.newPage.bind(browser);
  browser.newPage = (page) =>
    newPage({
      ...page,
      extraHTTPHeaders: { Authorization: `Bearer ${token}` },
    });
  return browser;
}
