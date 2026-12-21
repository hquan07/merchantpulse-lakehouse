import { defineConfig } from "@playwright/test";
const apiPort = Number(process.env.MP_TEST_API_PORT || "8090");
const uiPort = Number(process.env.MP_TEST_UI_PORT || "8092");
const origin = `http://127.0.0.1:${uiPort}`;
export default defineConfig({
  testDir: "./tests/e2e",
  fullyParallel: false,
  workers: 1,
  use: { baseURL: origin, headless: true },
  webServer: [
    {
      command: "node tests/mock-api.mjs",
      url: `http://127.0.0.1:${apiPort}/api/metadata`,
      reuseExistingServer: false,
    },
    {
      command: `npx --no-install next start --hostname 127.0.0.1 --port ${uiPort}`,
      url: origin,
      reuseExistingServer: false,
    },
  ],
  reporter: "list",
});
