import { afterEach, expect, it, vi } from "vitest";
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { CdcAnalytics } from "../src/components/cdc-analytics";
const nav = vi.hoisted(() => ({
  search: "source=cdc&window_minutes=15&start=2026-11-01",
  replace: vi.fn(),
  push: vi.fn(),
}));
vi.mock("next/navigation", () => ({
  useRouter: () => ({ replace: nav.replace, push: nav.push }),
  useSearchParams: () => new URLSearchParams(nav.search),
}));
vi.mock("../src/components/charts", () => ({
  Chart: ({
    title,
    x,
    bar,
    maxBarSize,
    rows,
  }: {
    title: string;
    x: string;
    bar?: boolean;
    maxBarSize?: number;
    rows: unknown[];
  }) => (
    <div
      role="group"
      aria-label={title}
      data-x={x}
      data-bar={String(!!bar)}
      data-max-bar-size={maxBarSize}
    >
      {JSON.stringify(rows)}
    </div>
  ),
}));
const summary = {
  revenue: "9007199254740993.25",
  net_revenue: "9007199254740993.25",
  txn_count: 2,
  failed_txn_count: 1,
  pos_txn_count: 1,
  qr_txn_count: 1,
  refund_amount: "0.00",
  refund_count: 0,
  refund_rate: "0",
  avg_ticket: "4503599627370496.625",
  success_rate: "0.6666666667",
  merchants: 1,
};
function fixture(minutes = 15) {
  return {
    status: "fresh",
    message: null,
    summary,
    chart: Array.from({ length: minutes }, (_, i) => ({
      ...summary,
      bucket_start: `2026-12-16T10:${String(i).padStart(2, "0")}:00+07:00`,
    })),
    merchants: [{ merchant_id: "P8_MERCHANT", ...summary }],
    stores: [{ merchant_id: "P8_MERCHANT", store_id: "P8_STORE", ...summary }],
    metadata: [{ merchant_id: "P8_MERCHANT", store_id: "P8_STORE" }],
    filters: {},
    window_minutes: minutes,
    window_start: "2026-12-16T10:00:00+07:00",
    window_end: "2026-12-16T10:15:00+07:00",
    latest_event_at: "2026-12-16T10:14:00+07:00",
    projection_updated_at: "2026-12-16T10:15:00+07:00",
    lag_seconds: 1,
    scope: "Demo CDC cô lập",
  };
}
afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
  vi.clearAllMocks();
});
it("overview uses CDC business KPI/chart and never requests batch metadata", async () => {
  const fetch = vi
    .fn()
    .mockResolvedValue(new Response(JSON.stringify(fixture())));
  vi.stubGlobal("fetch", fetch);
  const { container } = render(<CdcAnalytics tab="overview" />);
  expect(
    await screen.findByRole("group", { name: "Diễn biến doanh thu CDC" }),
  ).toBeInTheDocument();
  expect(container.querySelector(".metric-card strong")).toHaveTextContent(
    "9.007.199.254.740.993,25",
  );
  expect(fetch).toHaveBeenCalledTimes(1);
  expect(fetch.mock.calls[0][0]).toBe(
    "/api/dashboard/realtime/analytics?window_minutes=15",
  );
});
it("merchant analytics groups merchant revenue without linking to batch Merchant360", async () => {
  vi.stubGlobal(
    "fetch",
    vi.fn().mockResolvedValue(new Response(JSON.stringify(fixture()))),
  );
  render(<CdcAnalytics tab="merchant" />);
  const chart = await screen.findByRole("group", {
    name: "Merchant theo doanh thu CDC",
  });
  expect(chart).toHaveAttribute("data-x", "merchant_id");
  expect(chart).toHaveAttribute("data-bar", "true");
  expect(chart).toHaveAttribute("data-max-bar-size", "64");
  expect(screen.getByText(/1 merchant trong phạm vi CDC/)).toBeInTheDocument();
  expect(screen.queryByRole("link")).not.toBeInTheDocument();
  fireEvent.click(screen.getByRole("button", { name: "P8_MERCHANT" }));
  expect(nav.replace).toHaveBeenCalledWith(
    expect.stringContaining("merchant_id=P8_MERCHANT"),
    { scroll: false },
  );
});

it("merchant revenue ranking stays ordered by revenue when the table sorts failures", async () => {
  const body = fixture();
  body.merchants = [
    {
      ...summary,
      merchant_id: "HIGH_REVENUE",
      revenue: "100.00",
      failed_txn_count: 0,
    },
    {
      ...summary,
      merchant_id: "HIGH_FAILURES",
      revenue: "10.00",
      failed_txn_count: 9,
    },
  ];
  vi.stubGlobal(
    "fetch",
    vi.fn().mockResolvedValue(new Response(JSON.stringify(body))),
  );
  render(<CdcAnalytics tab="merchant" />);
  const chart = await screen.findByRole("group", {
    name: "Merchant theo doanh thu CDC",
  });
  fireEvent.change(screen.getByRole("combobox", { name: "Sắp xếp CDC" }), {
    target: { value: "failed_txn_count" },
  });
  const rows = JSON.parse(chart.textContent || "[]");
  expect(rows.map((row: { merchant_id: string }) => row.merchant_id)).toEqual([
    "HIGH_REVENUE",
    "HIGH_FAILURES",
  ]);
});
it("sales keeps window and store filters in the CDC source scope", async () => {
  vi.stubGlobal(
    "fetch",
    vi.fn().mockResolvedValue(new Response(JSON.stringify(fixture()))),
  );
  render(<CdcAnalytics tab="sales" />);
  await screen.findByRole("group", { name: "Diễn biến doanh thu CDC" });
  fireEvent.change(
    screen.getByRole("combobox", { name: "Cửa sổ phân tích CDC" }),
    { target: { value: "5" } },
  );
  expect(nav.replace).toHaveBeenCalledWith(
    expect.stringContaining("window_minutes=5"),
    { scroll: false },
  );
  fireEvent.change(screen.getByRole("combobox", { name: "Cửa hàng CDC" }), {
    target: { value: "P8_STORE" },
  });
  expect(nav.replace).toHaveBeenCalledWith(
    expect.stringContaining("store_id=P8_STORE"),
    { scroll: false },
  );
});
it("unavailable analytics has no invented zero KPI or chart", async () => {
  vi.stubGlobal(
    "fetch",
    vi.fn().mockResolvedValue(
      new Response(
        JSON.stringify({
          ...fixture(),
          status: "unavailable",
          message: "Phân tích CDC chưa sẵn sàng.",
          summary: null,
          chart: [],
          merchants: [],
          stores: [],
          metadata: [],
        }),
      ),
    ),
  );
  const { container } = render(<CdcAnalytics tab="overview" />);
  expect(
    await screen.findByText("Phân tích CDC chưa sẵn sàng."),
  ).toBeInTheDocument();
  expect(container.querySelectorAll(".metric-card")).toHaveLength(0);
  expect(
    screen.queryByRole("group", { name: "Diễn biến doanh thu CDC" }),
  ).not.toBeInTheDocument();
});

it("explains that polling a stopped producer does not create new payments", async () => {
  vi.stubGlobal(
    "fetch",
    vi.fn().mockResolvedValue(
      new Response(
        JSON.stringify({
          ...fixture(),
          producer: {
            status: "stopped",
            message:
              "Phiên phát đã hết thời gian; làm mới trang không tạo giao dịch mới.",
          },
        }),
      ),
    ),
  );
  render(<CdcAnalytics tab="overview" />);
  expect(
    await screen.findByText(/Phiên phát đã hết thời gian/),
  ).toHaveTextContent("Tự làm mới chỉ đọc lại dữ liệu CDC.");
});

it("shows original names with stable IDs, filters by ID and links to the actual batch profile", async () => {
  const body = {
    ...fixture(),
    merchants: [
      {
        ...summary,
        merchant_id: "M000001",
        merchant_name: "Tạp hóa An Khang",
        catalog_source: "baseline_copy",
      },
    ],
    metadata: [
      {
        merchant_id: "M000001",
        merchant_name: "Tạp hóa An Khang",
        store_id: "S000001",
        store_name: "Tạp hóa An Khang 31",
        catalog_source: "baseline_copy",
      },
    ],
  };
  vi.stubGlobal(
    "fetch",
    vi.fn().mockResolvedValue(new Response(JSON.stringify(body))),
  );
  render(<CdcAnalytics tab="merchant" />);
  await screen.findByRole("group", { name: "Merchant theo doanh thu CDC" });
  expect(
    screen.getByRole("option", { name: "Tạp hóa An Khang · M000001" }),
  ).toHaveValue("M000001");
  expect(
    screen.getByRole("link", { name: "Hồ sơ batch M000001" }),
  ).toHaveAttribute("href", "/merchants/M000001");
  expect(
    screen.getByText("Tạp hóa An Khang", { exact: true }),
  ).toBeInTheDocument();
  fireEvent.click(screen.getByRole("button", { name: "M000001" }));
  expect(nav.replace).toHaveBeenCalledWith(
    expect.stringContaining("merchant_id=M000001"),
    { scroll: false },
  );
});
