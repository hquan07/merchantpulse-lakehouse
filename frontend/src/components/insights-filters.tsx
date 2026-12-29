"use client";
import { ChevronDown, ChevronUp, SlidersHorizontal } from "lucide-react";
import { useState } from "react";
import {
  insightQuery,
  type InsightScope,
  type InsightView,
} from "@/lib/insights-scope";
import { SavedFilters } from "./saved-filters";

export function InsightsFilters({
  kind,
  scope,
  defaults,
  sort,
  collapsed,
  onToggle,
  onApply,
  onSort,
}: {
  kind: InsightView;
  scope: InsightScope;
  defaults: InsightScope;
  sort: string;
  collapsed: boolean;
  onToggle: () => void;
  onApply: (scope: InsightScope) => void;
  onSort: (sort: string) => void;
}) {
  // What is being typed; it starts again whenever the applied filter changes.
  const draftKey = JSON.stringify([kind, scope]);
  const [draftState, setDraftState] = useState({
    key: draftKey,
    values: scope,
  });
  if (draftState.key !== draftKey)
    setDraftState({ key: draftKey, values: scope });
  const draft = draftState.key === draftKey ? draftState.values : scope;
  const setDraft = (values: InsightScope) =>
    setDraftState({ key: draftKey, values });
  const apply = (next: InsightScope) => {
    setDraft(next);
    onApply(next);
  };
  return (
    <form
      className="panel insights-filters"
      onSubmit={(e) => {
        e.preventDefault();
        apply({
          ...draft,
          mcc: draft.mcc.trim(),
          merchant: draft.merchant.trim(),
        });
      }}
    >
      <div className="panel-heading filter-heading">
        <h2>
          <SlidersHorizontal size={16} /> Bộ lọc insight
        </h2>
        <button
          type="button"
          className="filter-toggle"
          aria-expanded={!collapsed}
          aria-controls="insights-filter-fields"
          onClick={onToggle}
        >
          {collapsed ? <ChevronDown size={15} /> : <ChevronUp size={15} />}
          {collapsed ? "Hiện bộ lọc" : "Thu gọn"}
        </button>
      </div>
      <div className="applied-filters" aria-label="Bộ lọc insight đã áp dụng">
        <span>
          Đã áp dụng · {scope.start} → {scope.end}
        </span>
        {(
          [
            ["mcc", scope.mcc],
            ["merchant", scope.merchant],
            ["severity", scope.severity],
          ] as const
        )
          .filter(([, value]) => value)
          .map(([key, value]) => (
            <button
              type="button"
              key={key}
              onClick={() => apply({ ...scope, [key]: "" })}
            >
              {key === "mcc"
                ? "MCC"
                : key === "merchant"
                  ? "Merchant"
                  : "Mức độ"}{" "}
              · {value} ×
            </button>
          ))}
        <SavedFilters
          scope={`insights:${kind}`}
          current={insightQuery(scope)}
          onApply={(values) =>
            apply({
              start: values.start,
              end: values.end,
              mcc: values.mcc_code || "",
              merchant: values.merchant_id || "",
              severity: values.severity || "",
            })
          }
          onReset={() => apply(defaults)}
        />
        <button type="button" onClick={() => apply(defaults)}>
          Đặt lại bộ lọc
        </button>
        {JSON.stringify(draft) !== JSON.stringify(scope) && (
          <strong role="status">Có thay đổi chưa áp dụng</strong>
        )}
        <details hidden={collapsed} className="advanced-switch">
          <summary>Bộ lọc nâng cao</summary>
        </details>
      </div>

      <div
        className="filter-grid insights-filter-grid"
        id="insights-filter-fields"
        hidden={collapsed}
      >
        <label>
          Từ ngày
          <input
            type="date"
            required
            value={draft.start}
            onChange={(e) => setDraft({ ...draft, start: e.target.value })}
          />
        </label>
        <label>
          Đến ngày
          <input
            type="date"
            required
            min={draft.start}
            value={draft.end}
            onChange={(e) => setDraft({ ...draft, end: e.target.value })}
          />
        </label>
        <label className="advanced-field">
          Ngành MCC
          <input
            aria-label="Ngành MCC"
            placeholder="Tất cả ngành"
            maxLength={12}
            value={draft.mcc}
            onChange={(e) => setDraft({ ...draft, mcc: e.target.value })}
          />
        </label>
        {kind !== "forecasts" && (
          <label className="advanced-field">
            Mã merchant
            <input
              aria-label="Mã merchant"
              placeholder="Ví dụ M000025"
              maxLength={64}
              value={draft.merchant}
              onChange={(e) => setDraft({ ...draft, merchant: e.target.value })}
            />
          </label>
        )}
        {kind === "alerts" && (
          <label>
            Mức cảnh báo
            <select
              aria-label="Mức cảnh báo"
              value={draft.severity}
              onChange={(e) => setDraft({ ...draft, severity: e.target.value })}
            >
              <option value="">Tất cả mức độ</option>
              <option value="high">Cao</option>
              <option value="medium">Trung bình</option>
            </select>
          </label>
        )}
        <div className="filter-commit">
          {" "}
          <label>
            Sắp xếp
            <select
              aria-label="Sắp xếp"
              value={sort}
              onChange={(e) => {
                onSort(e.target.value);
              }}
            >
              <option value="date">Ngày mới nhất</option>
              <option value="merchant">Mã merchant</option>
              {kind === "alerts" && (
                <option value="severity">Mức ưu tiên</option>
              )}
              {kind === "segments" && (
                <>
                  <option value="revenue">Doanh thu giảm dần</option>
                  <option value="growth">Tăng trưởng giảm dần</option>
                </>
              )}
            </select>
          </label>
          <button className="primary" type="submit">
            Áp dụng bộ lọc
          </button>
        </div>
      </div>
    </form>
  );
}
