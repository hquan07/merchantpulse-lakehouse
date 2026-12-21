import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import {
  ForecastPanel,
  PeerPanel,
  type Forecast,
} from "@/components/insight-details";
vi.mock("@/components/charts", () => ({
  Chart: () => <div data-testid="forecast-chart" />,
}));
describe("published insight details", () => {
  it("explains a merchant without eligible history", () => {
    render(<PeerPanel status="insufficient_history" />);
    expect(screen.getByText(/Chưa đủ điều kiện phân nhóm/)).toBeInTheDocument();
  });
  it("keeps undefined WAPE distinct from zero error", () => {
    const forecast: Forecast = {
      series_id: "SYSTEM",
      metric: "revenue",
      forecast_origin: "2026-11-30",
      model_version: "forecast_v1_seasonal_naive",
      chart: [],
      evaluation: {
        selected: "seasonal_naive",
        holdout: {
          seasonal_naive: {
            mae: 0,
            wape: null,
            absolute_error_by_horizon: [0, 0, 0, 0, 0, 0, 0],
          },
        },
      },
    };
    render(<ForecastPanel rows={[forecast]} />);
    expect(screen.getByText("Không xác định (mẫu số 0)")).toBeInTheDocument();
    expect(
      screen.getByText(/Dự báo 7 ngày từ snapshot 2026-11-30/),
    ).toBeInTheDocument();
  });
  it("shows the available state when no forecast is published", () => {
    render(<ForecastPanel rows={[]} />);
    expect(
      screen.getByText("Chưa có chuỗi đủ điều kiện dự báo."),
    ).toBeInTheDocument();
  });
});
