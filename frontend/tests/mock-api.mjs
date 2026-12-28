const apiPort = Number(process.env.MP_TEST_API_PORT || "8090");
// Explicit synthetic contract fixtures. Never imported by application code.
import { createServer } from "node:http";
const sortColumns = {
  overview: ["revenue", "net_revenue"],
  sales: [
    "revenue",
    "net_revenue",
    "txn_count",
    "avg_ticket",
    "success_rate",
    "refund_rate",
    "growth_pct",
  ],
  merchant: [
    "rank",
    "prev_rank",
    "rank_change",
    "revenue",
    "growth_pct",
    "percentile",
    "merchants_in_mcc",
  ],
  region: [
    "revenue",
    "txn_count",
    "merchant_count",
    "store_count",
    "same_period_prev_revenue",
    "growth_pct",
    "growth_rank",
  ],
  pos: ["txn_count", "core_amount", "switch_amount", "diff_amount"],
};
const freshness = [
  { table_name: "rpt_store_daily", gold_updated_at: "2026-12-12 10:00:00" },
];
const merchant = {
  merchant_id: "M000001",
  merchant_name: "Merchant thử nghiệm",
  revenue: "123456789012345.25",
  net_revenue: "120000000000000.25",
};
const dates = Array.from(
  { length: 7 },
  (_, i) => `2026-11-${String(i + 1).padStart(2, "0")}`,
);
const daily = dates.map((txn_date) => ({
  txn_date,
  revenue: "12345000.25",
  net_revenue: "12000000.25",
  txn_count: 100,
}));
const periods = [
  { period_type: "M", period_start: "2026-11-01", period_end: "2026-11-30" },
  { period_type: "M", period_start: "2026-10-01", period_end: "2026-10-31" },
  ...dates.map((d) => ({ period_type: "D", period_start: d, period_end: d })),
];
let history = [];
createServer(async (req, res) => {
  const u = new URL(req.url, `http://127.0.0.1:${apiPort}`);
  let status = 200;
  let body;
  const send = () => {
    res.writeHead(status, {
      "content-type": "application/json",
      "cache-control": "no-store",
    });
    res.end(JSON.stringify(body));
  };
  if (u.pathname === "/api/auth/session")
    body = { user: { name: "lan", role: "operator" } };
  else if (u.pathname === "/api/workflow/cases") {
    if (req.method === "POST") {
      let raw = "";
      for await (const chunk of req) raw += chunk;
      const data = JSON.parse(raw);
      const entry = {
        ...data,
        actor: "lan",
        version: history.length + 1,
        previous: history[0]?.status || "new",
        at: new Date().toISOString(),
        alert: {
          merchant_id: "M000001",
          incident_id: "abc",
          data_date: "2026-11-30",
          reason: "REVENUE_DROP",
          source: "ML",
        },
      };
      history.unshift(entry);
      body = entry;
    } else
      body = u.searchParams.has("id")
        ? { history }
        : { rows: history.slice(0, 1) };
  } else if (u.pathname === "/api/workflow/rules") body = { rows: [] };
  else if (u.pathname === "/api/freshness/batch")
    body = {
      status: "partial",
      checked_at: "2026-12-20T03:00:00Z",
      freshness,
      coverage: {
        first_day: "2026-11-01",
        last_day: "2026-11-30",
        expected_days: 30,
        reported_days: 30,
        complete_days: 29,
      },
    };
  else if (u.pathname === "/api/metadata")
    body = {
      sort_columns: sortColumns,
      periods,
      mcc: [{ mcc_code: "5812", mcc_name: "Ăn uống" }],
      provinces: [{ province_code: "HCM", province_name: "Hồ Chí Minh" }],
      areas: [{ area: "SOUTH" }],
      statuses: [
        "MATCHED",
        "AMOUNT_MISMATCH",
        "MISSING_IN_CORE",
        "MISSING_IN_SWITCH",
      ].map((recon_status) => ({ recon_status })),
      freshness,
    };
  else if (
    u.pathname.startsWith("/api/insights/") ||
    /\/api\/merchant\/[^/]+\/insights$/.test(u.pathname)
  ) {
    const alert = {
      incident_id: "abc",
      merchant_id: "M000001",
      data_date: "2026-11-30",
      first_date: "2026-11-30",
      reason: "REVENUE_DROP",
      metric: "revenue",
      actual: "4000000",
      baseline: 10000000,
      severity: "high",
      transaction_support: 100,
    };
    body = {
      status: "available",
      published_at: "2026-12-19T00:00:00Z",
      checked_at: "2026-12-20T03:00:00Z",
      run_id: "ux-fixture",
      data_date: "2026-11-30",
      data_start: "2026-11-01",
      merchants_to_review: 1,
      counts: [
        { kind: "alerts", n: 1 },
        { kind: "segments", n: 1 },
      ],
      rows: u.pathname.endsWith("/metadata")
        ? []
        : u.pathname.endsWith("/heatmap")
          ? [
              {
                merchant_id: "M000001",
                series: daily.map((row) => ({
                  ...row,
                  data_date: row.txn_date,
                  eligibility: "eligible",
                  signal_reasons: "REVENUE_DROP",
                })),
              },
            ]
          : u.pathname.endsWith("/alert-trend")
            ? [{ data_date: "2026-11-30", high: 1, medium: 0, low: 0 }]
            : u.pathname.startsWith("/api/merchant/")
              ? [
                  {
                    merchant_id: "M000001",
                    data_date: "2026-11-30",
                    series: daily.map((row) => ({
                      ...row,
                      data_date: row.txn_date,
                      revenue_baseline: "10000000",
                      anomaly_revenue: null,
                    })),
                    eligible_status: "insufficient_history",
                  },
                ]
              : [alert],
      count: 1,
    };
  } else if (u.pathname.startsWith("/api/merchant/"))
    body = {
      profile: u.pathname.endsWith("/EMPTY")
        ? []
        : [
            {
              ...merchant,
              cob_dt: "2026-11-30",
              mcc_name: "Ăn uống",
              size_tier: "SMALL",
              province_code: "HCM",
              revenue_30d: "123456789012345.25",
              txn_count_30d: 100,
              avg_ticket_30d: "12345.235",
              growth_15d: null,
              growth_mtd: 0.15,
            },
          ],
      recommendations: [
        { product_code: "SAVINGS", reason: "Dòng tiền ổn định (fixture)" },
      ],
      coverage: [],
      freshness,
    };
  else if (u.pathname === "/api/dashboard/realtime") {
    body = {
      status: "unavailable",
      generated_at: new Date().toISOString(),
      window_minutes: Number(u.searchParams.get("window_minutes") || 15),
      scope: "Fixture CDC",
      data: null,
      series: null,
      series_status: "unavailable",
      message: "Fixture không có CDC",
    };
  } else if (u.pathname === "/api/dashboard/realtime/analytics") {
    body = {
      status: "unavailable",
      message: "Fixture không có CDC",
      summary: null,
      chart: [],
      merchants: [],
      stores: [],
      metadata: [],
      filters: Object.fromEntries(u.searchParams),
      window_minutes: Number(u.searchParams.get("window_minutes") || 15),
      window_start: null,
      window_end: null,
      latest_event_at: null,
      projection_updated_at: null,
      lag_seconds: null,
      scope: "Fixture CDC",
    };
  } else if (u.pathname.startsWith("/api/dashboard/")) {
    const tab = u.pathname.split("/").at(-1);
    const filters = Object.fromEntries(u.searchParams);
    const page = Number(filters.page || 1);
    if (filters.merchant_id === "INVALID") {
      status = 400;
      body = { error: "Bộ lọc không hợp lệ" };
    } else if (filters.merchant_id === "DOWN") {
      status = 503;
      body = { error: "Trino is unavailable or timed out", retryable: true };
    } else {
      const rows =
        tab === "overview"
          ? Array.from({ length: page === 1 ? 25 : 1 }, (_, i) => ({
              ...merchant,
              merchant_id: `M${String(i + 1 + (page - 1) * 25).padStart(6, "0")}`,
              merchant_name: `Merchant thử nghiệm ${i + 1 + (page - 1) * 25}`,
            }))
          : tab === "sales"
            ? [
                {
                  ...merchant,
                  store_id: "S000001",
                  store_name: "Store thử nghiệm",
                  growth_pct: null,
                  success_rate: 0.97,
                },
              ]
            : tab === "merchant"
              ? [
                  {
                    ...merchant,
                    mcc_name: "Ăn uống",
                    rank: 8,
                    prev_rank: null,
                    rank_change: null,
                    growth_pct: null,
                    percentile: 0.2,
                  },
                ]
              : tab === "region"
                ? [
                    {
                      geo_level: filters.geo_level || "PROVINCE",
                      geo_code: "HCM",
                      geo_name: "Hồ Chí Minh",
                      revenue: "12345000.25",
                      txn_count: 100,
                      growth_pct: null,
                    },
                  ]
                : [
                    {
                      txn_date: "2026-11-01",
                      ...merchant,
                      recon_status: filters.recon_status || "AMOUNT_MISMATCH",
                      txn_count: 2,
                      core_amount: "200000",
                      switch_amount: "210000",
                      diff_amount: "-10000",
                    },
                  ];
      if (tab === "merchant") {
        const template = rows[0];
        rows.splice(
          0,
          rows.length,
          ...Array.from({ length: page === 1 ? 25 : 1 }, (_, i) => ({
            ...template,
            merchant_id: `M${String(i + 1 + (page - 1) * 25).padStart(6, "0")}`,
            merchant_name: `Merchant thử nghiệm ${i + 1 + (page - 1) * 25}`,
          })),
        );
      }
      for (const row of rows)
        for (const field of sortColumns[tab])
          if (!(field in row)) row[field] = 1;
      body = {
        summary: [
          {
            ...merchant,
            txn_count: 100,
            failed_txn_count: 3,
            refund_amount: "100000",
            refund_count: 2,
            avg_ticket: "369893.224994",
            success_rate: 0.97,
            refund_rate: 0.01,
            pos_txn_count: 60,
            qr_txn_count: 40,
            merchants: 26,
            regions: 1,
            core_amount: "200000",
            switch_amount: "210000",
            diff_amount: "-10000",
            absolute_group_diff: "10000",
            exception_count: 2,
            data_cob_dt: "2026-11-30",
          },
        ],
        rows: filters.merchant_id === "EMPTY" ? [] : rows,
        count: [
          {
            total:
              filters.merchant_id === "EMPTY"
                ? 0
                : ["overview", "merchant"].includes(tab)
                  ? 26
                  : 1,
          },
        ],
        chart:
          filters.merchant_id === "EMPTY"
            ? []
            : ["region", "merchant"].includes(tab)
              ? rows.slice(0, 10)
              : tab === "pos"
                ? [{ recon_status: "AMOUNT_MISMATCH", txn_count: 2 }]
                : daily,
        ...(tab === "merchant"
          ? {
              leaders_growth: rows
                .slice(0, 10)
                .map((r, i) => ({ ...r, growth_pct: 0.2 - i * 0.01 })),
              leaders_decline: rows
                .slice(0, 10)
                .map((r, i) => ({ ...r, growth_pct: -0.2 + i * 0.01 })),
            }
          : {}),
        trend: [
          {
            txn_date: "2026-11-01",
            diff_amount: "-10000",
            absolute_group_diff: "10000",
            core_amount: "200000",
            switch_amount: "210000",
          },
        ],
        filters,
        page_size: 25,
        comparison_complete: false,
        coverage: [{ current_complete: true, previous_complete: false }],
        freshness,
        cache_seconds: 30,
        query_contract: `Synthetic contract fixture: ${tab}`,
      };
    }
  } else {
    status = 404;
    body = { error: "Not found" };
  }
  send();
}).listen(apiPort, "127.0.0.1", () =>
  console.log(`Synthetic contract API on ${apiPort}`),
);
