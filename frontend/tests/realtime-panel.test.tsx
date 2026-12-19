import { afterEach, describe, expect, it, vi } from "vitest";
import {
  act,
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
} from "@testing-library/react";
import { RealtimePanel } from "../src/components/realtime-panel";
import type { RealtimeDashboard } from "../src/lib/types";

vi.mock("../src/components/charts", () => ({
  Chart: ({
    title,
    rows,
    scope,
  }: {
    title: string;
    rows: unknown[];
    scope: string;
  }) => (
    <div role="group" aria-label={title} data-scope={scope}>
      <output data-testid={title}>{JSON.stringify(rows)}</output>
    </div>
  ),
}));

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
  vi.useRealTimers();
});

function response(body: RealtimeDashboard) {
  return new Response(JSON.stringify(body), { status: 200 });
}

const base: RealtimeDashboard = {
  status: "fresh",
  message: null,
  data: {
    transaction_count: 2,
    amount_total: "9007199254740993.25",
    success_count: 1,
    failed_count: 1,
  },
  generated_at: "2026-12-16T10:00:00+07:00",
  latest_event_at: "2026-12-16T09:59:55+07:00",
  source_watermark_at: "2026-12-16T09:59:58+07:00",
  projection_updated_at: "2026-12-16T09:59:59+07:00",
  cutover_at: "2026-12-16T09:00:00+07:00",
  lag_seconds: 2,
  freshness_threshold_seconds: 60,
  window_minutes: 15,
  timezone: "Asia/Ho_Chi_Minh",
  scope: "Chỉ giao dịch sau CDC cutover",
};

function withSeries(minutes = 15): RealtimeDashboard {
  const end = Date.parse(base.source_watermark_at!);
  return {
    ...base,
    window_minutes: minutes,
    series_status: "available",
    series: Array.from({ length: minutes }, (_, i) => ({
      bucket_start: new Date(end - (minutes - i) * 60_000).toISOString(),
      bucket_end: new Date(end - (minutes - i - 1) * 60_000).toISOString(),
      transaction_count: i === minutes - 1 ? 2 : 0,
      success_count: i === minutes - 1 ? 1 : 0,
      failed_count: i === minutes - 1 ? 1 : 0,
      amount_total: i === minutes - 1 ? "9007199254740993.25" : "0.00",
    })),
  };
}

describe("CDC dashboard panel", () => {
  it("renders separate CDC charts and passes exact money strings", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(response(withSeries())));
    render(<RealtimePanel />);
    expect(
      await screen.findByRole("group", { name: "Giao dịch CDC theo phút" }),
    ).toBeInTheDocument();
    const rows = JSON.parse(
      screen.getByTestId("Amount CDC theo phút").textContent!,
    );
    expect(rows).toHaveLength(15);
    expect(rows.at(-1).amount_total).toBe("9007199254740993.25");
  });

  it("changing the CDC window requests its own bounded series", async () => {
    const fetch = vi
      .fn()
      .mockImplementation((path: string) =>
        Promise.resolve(
          response(
            withSeries(
              Number(
                new URL(path, "http://localhost").searchParams.get(
                  "window_minutes",
                ),
              ),
            ),
          ),
        ),
      );
    vi.stubGlobal("fetch", fetch);
    render(<RealtimePanel />);
    await screen.findByRole("group", { name: "Amount CDC theo phút" });
    fireEvent.change(screen.getByRole("combobox", { name: "Cửa sổ CDC" }), {
      target: { value: "5" },
    });
    await waitFor(() =>
      expect(
        JSON.parse(screen.getByTestId("Amount CDC theo phút").textContent!),
      ).toHaveLength(5),
    );
    expect(fetch.mock.calls.at(-1)?.[0]).toBe(
      "/api/dashboard/realtime?window_minutes=5",
    );
  });

  it("labels stale charts and avoids fabricated points for unavailable series", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue(response({ ...withSeries(), status: "stale" })),
    );
    const { unmount } = render(<RealtimePanel />);
    expect(
      await screen.findByRole("group", { name: "Amount CDC theo phút" }),
    ).toHaveAttribute("data-scope", expect.stringContaining("Dữ liệu đã cũ"));
    unmount();
    vi.stubGlobal(
      "fetch",
      vi
        .fn()
        .mockResolvedValue(
          response({ ...base, series: null, series_status: "unavailable" }),
        ),
    );
    render(<RealtimePanel />);
    expect(
      await screen.findByText(
        "Biểu đồ CDC chưa sẵn sàng cho phiên dữ liệu này.",
      ),
    ).toBeInTheDocument();
    expect(
      screen.queryByRole("group", { name: "Amount CDC theo phút" }),
    ).not.toBeInTheDocument();
  });
  it("only polls after opt-in and pauses subsequent refreshes", async () => {
    vi.useFakeTimers();
    const fetch = vi.fn().mockImplementation(async () => response(base));
    vi.stubGlobal("fetch", fetch);
    await act(async () => {
      render(<RealtimePanel />);
    });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(30_000);
    });
    expect(fetch).toHaveBeenCalledTimes(1);
    fireEvent.click(
      screen.getByRole("button", { name: "Bật tự làm mới · 15 giây" }),
    );
    await act(async () => {
      await vi.advanceTimersByTimeAsync(15_000);
    });
    expect(fetch).toHaveBeenCalledTimes(2);
    fireEvent.click(
      screen.getByRole("button", { name: "Tạm dừng tự làm mới" }),
    );
    await act(async () => {
      await vi.advanceTimersByTimeAsync(30_000);
    });
    expect(fetch).toHaveBeenCalledTimes(2);
  });

  it("shows an explicitly confirmed empty window", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue(
        response({
          ...base,
          data: {
            transaction_count: 0,
            amount_total: "0.00",
            success_count: 0,
            failed_count: 0,
          },
          latest_event_at: null,
        }),
      ),
    );
    render(<RealtimePanel />);
    expect(
      await screen.findByText(
        "Chưa có giao dịch sau cutover trong cửa sổ này.",
      ),
    ).toBeInTheDocument();
  });

  it("allows manual retry after API failure", async () => {
    vi.stubGlobal(
      "fetch",
      vi
        .fn()
        .mockRejectedValueOnce(new Error("Timeout"))
        .mockImplementation(async () => response(base)),
    );
    render(<RealtimePanel />);
    expect(await screen.findByRole("alert")).toHaveTextContent("Timeout");
    fireEvent.click(
      screen.getByRole("button", { name: "Tải lại giao dịch CDC" }),
    );
    expect(await screen.findByText("Mới")).toBeInTheDocument();
  });
  it("loads a separate post-cutover summary without losing decimal precision", async () => {
    const fetch = vi.fn().mockResolvedValue(response(base));
    vi.stubGlobal("fetch", fetch);
    render(<RealtimePanel />);
    expect(screen.getByText("Đang tải tổng hợp CDC…")).toBeInTheDocument();
    await screen.findByText("Giao dịch mới từ CDC");
    expect(
      await screen.findByText("9.007.199.254.740.993,25 ₫"),
    ).toBeInTheDocument();
    expect(
      screen.getByText(/^Chỉ giao dịch sau CDC cutover/),
    ).toBeInTheDocument();
    expect(screen.getByText("Bật tự làm mới · 15 giây")).toBeInTheDocument();
    expect(fetch).toHaveBeenCalledWith(
      "/api/dashboard/realtime?window_minutes=15",
      expect.objectContaining({ cache: "no-store" }),
    );
  });

  it("renders unavailable without turning missing data into zeros", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue(
        response({
          ...base,
          status: "unavailable",
          data: null,
          message: "Projection chưa sẵn sàng.",
        }),
      ),
    );
    render(<RealtimePanel />);
    expect(
      await screen.findByText("Projection chưa sẵn sàng."),
    ).toBeInTheDocument();
    expect(screen.queryByText("Giao dịch")).not.toBeInTheDocument();
    expect(screen.getByText("Không khả dụng")).toBeInTheDocument();
  });

  it("keeps stale figures labeled as stale", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue(
        response({
          ...base,
          status: "stale",
          message: "Dữ liệu đã cũ theo ngưỡng freshness cấu hình.",
        }),
      ),
    );
    render(<RealtimePanel />);
    expect(await screen.findByText("Đang cũ")).toBeInTheDocument();
    expect(
      screen.getByText(/Không coi số liệu này là trạng thái hiện tại/),
    ).toBeInTheDocument();
    await waitFor(() => expect(screen.getAllByText("1")).toHaveLength(2));
  });
});
