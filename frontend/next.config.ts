import type { NextConfig } from "next";
const upstream = new URL(
  process.env.API_INTERNAL_URL || "http://127.0.0.1:8090",
);
if (
  !["http:", "https:"].includes(upstream.protocol) ||
  upstream.username ||
  upstream.password ||
  upstream.pathname !== "/" ||
  upstream.search ||
  upstream.hash
)
  throw new Error(
    "API_INTERNAL_URL must be an HTTP origin without credentials",
  );
const config: NextConfig = {
  poweredByHeader: false,
  distDir:
    process.env.DASHBOARD_PRODUCTION === "1" ? ".next-production" : ".next",
  async rewrites() {
    return [
      {
        source: "/api/auth/:path*",
        destination: `${upstream.origin}/api/auth/:path*`,
      },
      {
        source: "/api/workflow/:path*",
        destination: `${upstream.origin}/api/workflow/:path*`,
      },
      {
        source: "/api/service-status",
        destination: `${upstream.origin}/api/service-status`,
      },
      {
        source: "/api/freshness/batch",
        destination: `${upstream.origin}/api/freshness/batch`,
      },
      {
        source: "/api/insights/:path*",
        destination: `${upstream.origin}/api/insights/:path*`,
      },
      {
        source: "/api/merchant/:id/insights",
        destination: `${upstream.origin}/api/merchant/:id/insights`,
      },
      {
        source: "/api/metadata",
        destination: `${upstream.origin}/api/metadata`,
      },
      {
        source: "/api/dashboard/:tab/export",
        destination: `${upstream.origin}/api/dashboard/:tab/export`,
      },
      ...["overview", "sales", "merchant", "region", "pos"].map((tab) => ({
        source: `/api/dashboard/${tab}`,
        destination: `${upstream.origin}/api/dashboard/${tab}`,
      })),
      {
        source: "/api/dashboard/realtime/analytics",
        destination: `${upstream.origin}/api/dashboard/realtime/analytics`,
      },
      {
        source: "/api/dashboard/realtime",
        destination: `${upstream.origin}/api/dashboard/realtime`,
      },
      {
        source: "/api/merchant/:id",
        destination: `${upstream.origin}/api/merchant/:id`,
      },
    ];
  },
  async headers() {
    return [
      {
        source: "/:path*",
        headers: [
          {
            key: "X-MerchantPulse-Build",
            value: process.env.MP_DASHBOARD_BUILD_ID || "development",
          },
          { key: "X-Content-Type-Options", value: "nosniff" },
          { key: "X-Frame-Options", value: "DENY" },
          { key: "Referrer-Policy", value: "same-origin" },
          {
            key: "Content-Security-Policy",
            value:
              "default-src 'self'; script-src 'self' 'unsafe-inline'" +
              (process.env.NODE_ENV === "development" ? " 'unsafe-eval'" : "") +
              "; style-src 'self' 'unsafe-inline'; connect-src 'self'; img-src 'self' data:; font-src 'self'; object-src 'none'; base-uri 'self'; frame-ancestors 'none'",
          },
        ],
      },
    ];
  },
};
export default config;
