"use client";
import { useEffect, useRef, useState } from "react";
import { failure, workflow } from "./workflow";
import { useCanOperate } from "./auth-gate";

type Rule = {
  id: string;
  metric: string;
  threshold: string;
  unit: string;
  start: string;
  end: string;
  version: number;
  severity: string;
  hits: { d: string; actual: string }[];
  missing: number;
  observed: number;
  preview: string;
  created: number;
};
export function Thresholds({
  range,
}: {
  range: { start: string; end: string };
}) {
  const canOperate = useCanOperate();
  const [rules, setRules] = useState<Rule[]>([]),
    [preview, setPreview] = useState<Rule>(),
    [busy, setBusy] = useState(false),
    [message, setMessage] = useState("");
  const [metric, setMetric] = useState("revenue");
  const token = useRef("");
  useEffect(() => {
    workflow<{ rows: Rule[] }>("rules")
      .then((r) => setRules(r.rows))
      .catch((e) => setMessage(failure(e)));
  }, []);
  return (
    <details className="case-thresholds">
      <summary>Ngưỡng KPI theo merchant</summary>
      <p>
        Tạo hồ sơ khi chỉ số theo ngày thấp hơn ngưỡng. Chỉ đánh giá ngày đủ dữ
        liệu trong khoảng đã chọn. Ngưỡng đã lưu được đánh giá tự động cho mỗi
        ngày mới; lưu lại với ngưỡng 0 để tắt.
      </p>
      {!canOperate && (
        <p className="scope-note">
          Chỉ xem ngưỡng đã lưu. Cần quyền vận hành để tạo hoặc thay đổi ngưỡng.
        </p>
      )}
      {canOperate && (
        <form
          onChange={() => {
            setPreview(undefined);
            setMessage("");
            token.current = "";
          }}
          onSubmit={async (e) => {
            e.preventDefault();
            if (!canOperate || busy) return;
            const data = Object.fromEntries(new FormData(e.currentTarget));
            setBusy(true);
            try {
              if (!preview) {
                const result = await workflow<Rule>("preview", data);
                setPreview(result);
                token.current = crypto.randomUUID();
                setMessage("");
              } else {
                const result = await workflow<Rule>("rules", {
                  ...data,
                  preview: preview.preview,
                  request_id: token.current,
                  version: rules.find((r) => r.id === preview.id)?.version || 0,
                });
                setRules([result, ...rules]);
                setMessage(
                  "Đã lưu phiên bản " +
                    result.version +
                    " · " +
                    result.created +
                    " hồ sơ mới.",
                );
                setPreview(undefined);
                window.dispatchEvent(new Event("mp-cases"));
              }
            } catch (err) {
              setMessage(failure(err));
            } finally {
              setBusy(false);
            }
          }}
        >
          <fieldset disabled={busy}>
            <label>
              Merchant
              <input
                required
                name="merchant_id"
                maxLength={64}
                placeholder="M000001"
              />
            </label>
            <label>
              Chỉ số
              <select
                name="metric"
                value={metric}
                onChange={(e) => setMetric(e.target.value)}
              >
                <option value="revenue">Doanh thu</option>
                <option value="txn_count">Giao dịch thành công</option>
              </select>
            </label>
            <input
              name="unit"
              type="hidden"
              value={metric === "revenue" ? "VND" : "count"}
            />
            <label>
              Ngưỡng ({metric === "revenue" ? "VND" : "giao dịch"})
              <input
                name="threshold"
                type="number"
                min="0"
                required
                step={metric === "revenue" ? "0.01" : "1"}
              />
            </label>
            <label>
              Mức độ
              <select name="severity">
                <option value="high">Cao</option>
                <option value="medium">Trung bình</option>
                <option value="low">Thấp</option>
              </select>
            </label>
            <label>
              Từ ngày
              <input
                name="start"
                type="date"
                required
                defaultValue={range.start}
              />
            </label>
            <label>
              Đến ngày
              <input name="end" type="date" required defaultValue={range.end} />
            </label>
            <button>
              {preview ? "Lưu và đánh giá" : "Xem trước tác động"}
            </button>
          </fieldset>
          {preview && (
            <p role="status">
              {preview.hits.length}/{preview.observed} ngày dưới ngưỡng · thiếu{" "}
              {preview.missing} ngày.{" "}
              {preview.hits
                .slice(0, 5)
                .map((h) => h.d + " (" + h.actual + ")")
                .join(", ")}
            </p>
          )}
          {message && <p role="status">{message}</p>}
        </form>
      )}
      <ul>
        {rules.map((r) => (
          <li key={r.id + r.version}>
            {r.id} · v{r.version} · {r.threshold} {r.unit} · {r.severity} ·{" "}
            {r.start} → {r.end} · {r.hits.length} ngày dưới ngưỡng
          </li>
        ))}
      </ul>
      {!rules.length && !message && <p>Chưa có ngưỡng KPI đã lưu.</p>}
      {!canOperate && message && <p role="status">{message}</p>}
    </details>
  );
}
