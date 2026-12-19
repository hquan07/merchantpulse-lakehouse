"use client";

import { useState } from "react";
import { Chart } from "./charts";
import type { Row } from "@/lib/types";

type Metric = { k: number; precision_at_k: number; recall_at_k: number };
type Suite = {
  budget_per_scenario: number;
  results: Record<
    string,
    {
      methods: Partial<Record<Method, Metric>>;
      controls: number;
      injected: number;
    }
  >;
};
type Training = {
  seed: number;
  epochs: number;
  best_validation_loss: number;
  validation_curve: number[];
};
export type ModelEvaluation = {
  train_end?: string;
  validation_end?: string;
  holdout_start?: string;
  train_rows?: number;
  validation_rows?: number;
  holdout_rows?: number;
  production_detector?: string;
  scenario_validation?: Suite;
  scenario_holdout?: Suite;
  deep_learning?: Training & {
    architecture: number[];
    second_seed?: Training;
    top20_seed_jaccard?: number;
    promoted: boolean;
    holdout_used_for_training: boolean;
  };
};
const methods = ["baseline", "isolation_forest", "autoencoder"] as const;
type Method = (typeof methods)[number];
const methodLabels = {
  baseline: "Baseline",
  isolation_forest: "Isolation Forest",
  autoencoder: "Autoencoder · DL",
};
const scenarios: Record<string, string> = {
  REVENUE_DROP: "Doanh thu giảm",
  REVENUE_SPIKE: "Doanh thu tăng",
  TRANSACTION_DROP: "Giao dịch giảm",
  TRANSACTION_SPIKE: "Giao dịch tăng",
  FAILED_RATE_SPIKE: "Thất bại tăng",
  REFUND_SPIKE: "Hoàn tiền tăng",
  ACTIVITY_GAP: "Ngừng hoạt động",
};
const percent = (value?: number) =>
  value == null
    ? "—"
    : `${new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 2 }).format(value * 100)}%`;
const count = (value?: number) =>
  value == null ? "—" : value.toLocaleString("vi-VN");

export function ModelEvaluationPanel({
  evaluation,
  runId,
}: {
  evaluation?: ModelEvaluation;
  runId?: string;
}) {
  const [showExperiment, setShowExperiment] = useState(false);
  const [split, setSplit] = useState<"holdout" | "validation">("holdout");
  const [metric, setMetric] = useState<"precision_at_k" | "recall_at_k">(
    "precision_at_k",
  );
  const dl = evaluation?.deep_learning;
  const suite =
    split === "holdout"
      ? evaluation?.scenario_holdout
      : evaluation?.scenario_validation;
  if (!dl || !suite || !Object.keys(suite.results).length)
    return (
      <section className="panel insights-state" role="status">
        <h2>Chưa có đánh giá model</h2>
        <p>Run này chưa publish đủ kết quả so sánh ML/DL.</p>
      </section>
    );
  const average = (data: Suite | undefined, method: Method) => {
    const values = Object.values(data?.results || {}).flatMap((r) => {
      const value = r.methods[method]?.precision_at_k;
      return value == null ? [] : [value];
    });
    return values.length
      ? values.reduce((a, b) => a + b, 0) / values.length
      : undefined;
  };
  const comparison = Object.entries(suite.results).map(
    ([scenario, result]): Row => ({
      scenario,
      ...Object.fromEntries(
        methods.map((method) => {
          const value = result.methods[method]?.[metric];
          return [method, value == null ? null : value * 100];
        }),
      ),
    }),
  );
  const summary = (
    [
      ["Validation", evaluation?.scenario_validation],
      ["Holdout", evaluation?.scenario_holdout],
    ] as const
  ).map(([sample, data]): Row => ({
    sample,
    ...Object.fromEntries(
      methods.map((method) => {
        const value = average(data, method);
        return [method, value == null ? null : value * 100];
      }),
    ),
  }));
  const curves = [dl, dl.second_seed];
  const loss = Array.from(
    { length: Math.max(...curves.map((c) => c?.validation_curve.length || 0)) },
    (_, i): Row => ({
      epoch: i + 1,
      seed_primary: dl.validation_curve[i] ?? null,
      seed_secondary: dl.second_seed?.validation_curve[i] ?? null,
    }),
  );
  const gain = average(evaluation?.scenario_holdout, "autoencoder");
  const baseline = average(evaluation?.scenario_holdout, "baseline");
  const delta = gain == null || baseline == null ? undefined : gain - baseline;
  const scope = `Run ${runId || "—"} · fixture kiểm soát · đơn vị %`;
  return (
    <section
      className="model-evaluation"
      aria-label="Đánh giá ML và Deep Learning"
    >
      <section className="panel model-decision">
        <div>
          <span className="model-experiment">
            {dl.promoted ? "Đạt điều kiện phục vụ" : "DL · Thử nghiệm"}
          </span>
          <h2>Dense Autoencoder</h2>
          <p>
            {dl.promoted
              ? "Model đã đạt điều kiện theo đánh giá được publish."
              : "Autoencoder chưa cải thiện nhất quán so với baseline trên validation và holdout."}
          </p>
          <p>
            Detector đang phục vụ{" "}
            <strong>{evaluation?.production_detector || "Chưa công bố"}</strong>
          </p>
        </div>
      </section>
      <div className="insights-stats model-metrics">
        <article className="insights-stat">
          <span className="insights-caption">Autoencoder · Holdout P@20</span>
          <strong>{percent(gain)}</strong>
          <p>Trung bình đều các kịch bản kiểm soát</p>
        </article>
        <article className="insights-stat">
          <span className="insights-caption">Chênh lệch với baseline</span>
          <strong>
            {delta == null
              ? "—"
              : `${delta > 0 ? "+" : ""}${new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 2 }).format(delta * 100)} đpt`}
          </strong>
          <p>Điểm phần trăm trên holdout</p>
        </article>
        <article className="insights-stat">
          <span className="insights-caption">
            Độ trùng top-20 giữa hai seed
          </span>
          <strong>{percent(dl.top20_seed_jaccard)}</strong>
          <p>Jaccard · giao chia hợp hai tập cảnh báo</p>
        </article>
      </div>
      <div className="model-evaluation-notice">
        <p>
          Mỗi kịch bản sử dụng dữ liệu mô phỏng có chèn bất thường ở mức
          feature. Kết quả đo khả năng tìm lại các mẫu đã chèn, chưa phản ánh độ
          chính xác phát hiện gian lận thực tế.
        </p>
        <p>Đánh giá thuộc toàn bộ run, độc lập với bộ lọc merchant và MCC.</p>
      </div>
      <section className="panel model-chart-panel">
        <Chart
          showTitle
          bar
          title="So sánh tổng quan ML/DL"
          yDomain={[0, 100]}
          rows={summary}
          x="sample"
          series={[...methods]}
          labelOverrides={methodLabels}
          scope={`Precision@20 trung bình (%) · ${scope}`}
        />
      </section>
      <section className="panel model-chart-panel">
        <div className="model-chart-filters">
          <label>
            Tập đánh giá
            <select
              aria-label="Tập đánh giá"
              value={split}
              onChange={(e) => setSplit(e.target.value as typeof split)}
            >
              <option value="holdout">Holdout</option>
              <option value="validation">Validation</option>
            </select>
          </label>
          <label>
            Chỉ số đánh giá
            <select
              aria-label="Chỉ số đánh giá"
              value={metric}
              onChange={(e) => setMetric(e.target.value as typeof metric)}
            >
              <option value="precision_at_k">
                Precision@{suite.budget_per_scenario}
              </option>
              <option value="recall_at_k">
                Recall@{suite.budget_per_scenario}
              </option>
            </select>
          </label>
        </div>
        <Chart
          showTitle
          bar
          title="Hiệu quả theo kịch bản bất thường"
          yDomain={[0, 100]}
          rows={comparison}
          x="scenario"
          xLabels={scenarios}
          series={[...methods]}
          labelOverrides={methodLabels}
          scope={`${split === "holdout" ? "Holdout" : "Validation"} · ${metric === "precision_at_k" ? "Precision" : "Recall"}@${suite.budget_per_scenario} (%) · ${scope}`}
        />
        <p className="insights-caption">
          Precision là tỷ lệ mẫu được chèn trong các cảnh báo được chọn. Recall
          là tỷ lệ mẫu được chèn đã được tìm lại. Ngân sách{" "}
          {suite.budget_per_scenario} cảnh báo cho mỗi kịch bản.
        </p>
        <div className="table-scroll">
          <table className="numeric-table">
            <caption>
              Quy mô fixture của tập{" "}
              {split === "holdout" ? "holdout" : "validation"}
            </caption>
            <thead>
              <tr>
                <th>Kịch bản</th>
                <th>Mẫu đối chứng</th>
                <th>Mẫu chèn bất thường</th>
              </tr>
            </thead>
            <tbody>
              {Object.entries(suite.results).map(([name, r]) => (
                <tr key={name}>
                  <td>{scenarios[name] || name}</td>
                  <td>{count(r.controls)}</td>
                  <td>{count(r.injected)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>
      <details
        className="panel model-chart-panel"
        onToggle={(event) => setShowExperiment(event.currentTarget.open)}
      >
        <summary>Chi tiết thí nghiệm Autoencoder</summary>{" "}
        <div
          className="model-architecture"
          aria-label={`Kiến trúc ${dl.architecture.join(" → ")}`}
        >
          {dl.architecture.map((size, i) => (
            <span key={i} className={i === 2 ? "model-bottleneck" : ""}>
              <strong>{size}</strong>
              <small>
                {i === 0
                  ? "Đầu vào"
                  : i === dl.architecture.length - 1
                    ? "Tái tạo"
                    : i === 2
                      ? "Nén"
                      : "Ẩn"}
              </small>
            </span>
          ))}
        </div>
        {showExperiment && (
          <Chart
            showTitle
            title="Lỗi tái tạo trên validation theo epoch"
            rows={loss}
            x="epoch"
            series={
              dl.second_seed
                ? ["seed_primary", "seed_secondary"]
                : ["seed_primary"]
            }
            labelOverrides={{
              seed_primary: `Seed ${dl.seed}`,
              seed_secondary: `Seed ${dl.second_seed?.seed}`,
            }}
            scope="MSE trên feature đã chuẩn hóa · thấp hơn là tốt hơn · chỉ số validation"
          />
        )}
        <div className="table-scroll">
          <table className="numeric-table">
            <caption>Thông số huấn luyện Autoencoder</caption>
            <thead>
              <tr>
                <th>Seed</th>
                <th>Số epoch đã chạy</th>
                <th>MSE validation tốt nhất</th>
              </tr>
            </thead>
            <tbody>
              {curves.flatMap((c) =>
                c
                  ? [
                      <tr key={c.seed}>
                        <td>{c.seed}</td>
                        <td>{c.epochs}</td>
                        <td>
                          {new Intl.NumberFormat("vi-VN", {
                            maximumFractionDigits: 6,
                          }).format(c.best_validation_loss)}
                        </td>
                      </tr>,
                    ]
                  : [],
              )}
            </tbody>
          </table>
        </div>
        <p className="insights-caption">
          Giữ checkpoint có lỗi validation tốt nhất.{" "}
          {dl.holdout_used_for_training
            ? "Holdout đã tham gia huấn luyện theo manifest của run này."
            : "Holdout được tách riêng và không dùng để huấn luyện."}{" "}
          Độ trùng top-20 được đo trên các dòng holdout gốc giữa hai seed.
        </p>
      </details>
      <section className="panel model-split-panel">
        <h2>Phân tách dữ liệu theo thời gian</h2>
        <div>
          <p>
            <strong>Train</strong>
            <span>Đến {evaluation?.train_end || "—"}</span>
            <span>{count(evaluation?.train_rows)} dòng merchant/ngày</span>
          </p>
          <p>
            <strong>Validation</strong>
            <span>Sau train đến {evaluation?.validation_end || "—"}</span>
            <span>{count(evaluation?.validation_rows)} dòng merchant/ngày</span>
          </p>
          <p>
            <strong>Holdout</strong>
            <span>Từ {evaluation?.holdout_start || "—"}</span>
            <span>{count(evaluation?.holdout_rows)} dòng merchant/ngày</span>
          </p>
        </div>
      </section>
    </section>
  );
}
