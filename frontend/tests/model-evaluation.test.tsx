import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  ModelEvaluationPanel,
  type ModelEvaluation,
} from "@/components/model-evaluation";
import type { Row } from "@/lib/types";

afterEach(cleanup);

vi.mock("@/components/charts", () => ({
  Chart: ({ title, rows }: { title: string; rows: Row[] }) => (
    <div data-testid={title}>{JSON.stringify(rows)}</div>
  ),
}));
const fixture = (precision: number, recall: number) => ({
  budget_per_scenario: 20,
  results: {
    REVENUE_DROP: {
      controls: 100,
      injected: 30,
      methods: {
        autoencoder: { k: 20, precision_at_k: precision, recall_at_k: recall },
      },
    },
  },
});
const evaluation: ModelEvaluation = {
  production_detector: "median_mad_v1",
  scenario_holdout: fixture(0.25, 1 / 6),
  scenario_validation: fixture(0.3, 0.2),
  deep_learning: {
    seed: 42,
    epochs: 2,
    architecture: [9, 16, 4, 16, 9],
    validation_curve: [1, 0.02],
    best_validation_loss: 0.02,
    promoted: false,
    holdout_used_for_training: false,
    second_seed: {
      seed: 43,
      epochs: 1,
      validation_curve: [0.9],
      best_validation_loss: 0.9,
    },
  },
};
describe("published ML/DL evaluation", () => {
  it("switches independent evaluation sets and metrics without inventing missing results", () => {
    render(<ModelEvaluationPanel evaluation={evaluation} runId="published" />);
    const chart = screen.getByTestId("Hiệu quả theo kịch bản bất thường");
    expect(chart).toHaveTextContent('"autoencoder":25');
    expect(chart).toHaveTextContent('"baseline":null');
    fireEvent.change(screen.getByLabelText("Tập đánh giá"), {
      target: { value: "validation" },
    });
    expect(chart).toHaveTextContent('"autoencoder":30');
    fireEvent.change(screen.getByLabelText("Chỉ số đánh giá"), {
      target: { value: "recall_at_k" },
    });
    expect(chart).toHaveTextContent('"autoencoder":20');
    expect(screen.getByText("DL · Thử nghiệm")).toBeInTheDocument();
    expect(screen.getByText("median_mad_v1")).toBeInTheDocument();
    const experiment = screen
      .getByText("Chi tiết thí nghiệm Autoencoder")
      .closest("details")!;
    expect(
      screen.queryByTestId("Lỗi tái tạo trên validation theo epoch"),
    ).not.toBeInTheDocument();
    experiment.open = true;
    fireEvent(experiment, new Event("toggle"));
    expect(
      screen.getByTestId("Lỗi tái tạo trên validation theo epoch"),
    ).toHaveTextContent('"epoch":2,"seed_primary":0.02,"seed_secondary":null');
  });
  it("handles runs predating evaluation publication", () => {
    render(<ModelEvaluationPanel />);
    expect(screen.getByRole("status")).toHaveTextContent(
      "Chưa có đánh giá model",
    );
    expect(
      screen.queryByTestId("So sánh tổng quan ML/DL"),
    ).not.toBeInTheDocument();
  });
});
