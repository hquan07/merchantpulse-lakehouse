import { defineConfig } from "@playwright/test";
export default defineConfig({
  testDir: "./tests/e2e",
  fullyParallel: false,
  workers: 1,
  use: { baseURL: "http://127.0.0.1:8092", headless: true },
  webServer: [
    {
      command: "node tests/mock-api.mjs",
      url: "http://127.0.0.1:8090/api/metadata",
      reuseExistingServer: false,
    },
    {
      command: "npm run start",
      url: "http://127.0.0.1:8092",
      reuseExistingServer: false,
    },
  ],
  reporter: "list",
});
