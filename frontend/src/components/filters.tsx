"use client";
import { useId, useState } from "react";
import { ChevronDown, ChevronUp, SlidersHorizontal } from "lucide-react";
import { fields, screens, labels } from "@/lib/screens";
import type { Filters as State, Metadata, Tab } from "@/lib/types";
import { SavedFilters } from "./saved-filters";
export function FilterBar({
  tab,
  meta,
  filters,
  onApply,
  collapsed,
  onToggle,
}: {
  tab: Tab;
  meta: Metadata;
  filters: State;
  onApply: (values: State) => void;
  collapsed: boolean;
  onToggle: () => void;
}) {
  const controlsId = useId();
  const [dirty, setDirty] = useState(false);
  const advanced = new Set(["merchant_id", "store_id", "geo_code", "area"]);
  const chipKeys = ["search", ...fields[tab]].filter(
    (key) =>
      filters[key] && !(key === "geo_level" && filters[key] === "PROVINCE"),
  );
  const reset = () =>
    onApply({
      ...Object.fromEntries(Object.keys(filters).map((key) => [key, ""])),
      page: "1",
    });

  const select = (
    key: string,
    label: string,
    opts: [string, string][],
    all = true,
  ) => (
    <label
      key={key}
      className={advanced.has(key) ? "advanced-field" : undefined}
    >
      {label}
      <select name={key} defaultValue={filters[key] || ""}>
        {all && <option value="">Tất cả</option>}
        {opts.map(([v, l]) => (
          <option key={v} value={v}>
            {l}
          </option>
        ))}
      </select>
    </label>
  );
  const input = (key: string, label: string, placeholder?: string) => (
    <label
      key={key}
      className={advanced.has(key) ? "advanced-field" : undefined}
    >
      {label}
      <input
        name={key}
        defaultValue={filters[key] || ""}
        maxLength={64}
        placeholder={placeholder}
      />
    </label>
  );
  return (
    <form
      className={`filters panel${collapsed ? " filters-collapsed" : ""}`}
      onChange={() => setDirty(true)}
      onSubmit={(e) => {
        e.preventDefault();
        const values: State = {};
        new FormData(e.currentTarget).forEach(
          (v, k) => (values[k] = String(v)),
        );
        if (values.period) {
          const [kind, start, end] = values.period.split("|");
          Object.assign(values, { period_type: kind, start, end });
          delete values.period;
        }
        setDirty(false);
        onApply({ ...values, page: "1" });
      }}
    >
      <div className="panel-heading filter-heading">
        <h2>
          <SlidersHorizontal size={16} /> Phạm vi báo cáo
        </h2>
        <div className="filter-heading-actions">
          <SavedFilters
            scope={`batch:${tab}`}
            current={filters}
            meta={meta}
            onApply={(values) => onApply({ ...values, page: "1" })}
            onReset={reset}
          />
          {!collapsed && (
            <span className="filter-hint">Áp dụng để cập nhật dữ liệu</span>
          )}
          <button
            type="button"
            className="filter-toggle"
            aria-expanded={!collapsed}
            aria-controls={controlsId}
            onClick={onToggle}
          >
            {collapsed ? <ChevronDown size={15} /> : <ChevronUp size={15} />}
            {collapsed ? "Hiện bộ lọc" : "Ẩn bộ lọc"}
          </button>
        </div>
      </div>
      <div className="applied-filters" aria-label="Bộ lọc đã áp dụng">
        <span>
          Đã áp dụng · {filters.start} → {filters.end}
        </span>
        {chipKeys.map((key) => (
          <button
            type="button"
            key={key}
            aria-label={`Xóa ${labels[key] || key}`}
            onClick={() =>
              onApply({
                [key]: key === "geo_level" ? "PROVINCE" : "",
                page: "1",
                ...(key === "geo_level"
                  ? { geo_code: "", province_code: "" }
                  : {}),
              })
            }
          >
            {labels[key] || key} · {filters[key]} ×
          </button>
        ))}
        <button type="button" onClick={reset}>
          Đặt lại bộ lọc
        </button>
        {dirty && <strong role="status">Có thay đổi chưa áp dụng</strong>}
        <details hidden={collapsed} className="advanced-switch">
          <summary>Bộ lọc nâng cao</summary>
        </details>
      </div>
      <div id={controlsId} hidden={collapsed} className="filter-fields">
        <div className="filter-grid">
          {["overview", "pos"].includes(tab) ? (
            <>
              <label>
                Từ ngày
                <input
                  type="date"
                  name="start"
                  required
                  defaultValue={filters.start}
                />
              </label>
              <label>
                Đến ngày
                <input
                  type="date"
                  name="end"
                  required
                  defaultValue={filters.end}
                />
              </label>
            </>
          ) : (
            <label>
              Kỳ Gold có sẵn
              <select
                name="period"
                defaultValue={`${filters.period_type}|${filters.start}|${filters.end}`}
              >
                {meta.periods.map((p) => {
                  const v = `${p.period_type}|${p.period_start}|${p.period_end}`;
                  return (
                    <option key={v} value={v}>
                      {p.period_type} · {String(p.period_start)} →{" "}
                      {String(p.period_end)}
                    </option>
                  );
                })}
              </select>
            </label>
          )}
          {input("search", "Tìm theo tên", "Merchant, cửa hàng, khu vực…")}
          {fields[tab].includes("province_code") &&
            select(
              "province_code",
              "Tỉnh / thành",
              meta.provinces.map((p) => [
                String(p.province_code),
                `${p.province_code} · ${p.province_name}`,
              ]),
            )}
          {fields[tab].includes("mcc_code") &&
            select(
              "mcc_code",
              "Ngành MCC",
              meta.mcc.map((p) => [
                String(p.mcc_code),
                `${p.mcc_code} · ${p.mcc_name}`,
              ]),
            )}
          {fields[tab].includes("merchant_id") &&
            input("merchant_id", "Mã merchant", "Ví dụ: M000001")}
          {fields[tab].includes("store_id") &&
            input("store_id", "Mã cửa hàng", "Ví dụ: S000001")}
          {tab === "region" && (
            <>
              {select(
                "geo_level",
                "Cấp địa lý",
                [
                  ["PROVINCE", "Tỉnh / thành"],
                  ["DISTRICT", "Quận / huyện"],
                  ["BRANCH", "Chi nhánh"],
                ],
                false,
              )}
              {select(
                "area",
                "Vùng",
                meta.areas.map((p) => [String(p.area), String(p.area)]),
              )}
              {input("geo_code", "Mã khu vực")}
            </>
          )}
          {tab === "pos" &&
            select("recon_status", "Trạng thái", [
              ["EXCEPTIONS", "Tất cả sai lệch"],
              ...meta.statuses.map(
                (p) =>
                  [String(p.recon_status), String(p.recon_status)] as [
                    string,
                    string,
                  ],
              ),
            ])}
          <div className="filter-commit">
            {" "}
            {select(
              "sort",
              "Sắp xếp",
              [
                ...Object.entries(screens[tab].sort),
                ...(meta.sort_columns?.[tab] || []).flatMap(
                  (column) =>
                    [
                      [`${column}_asc`, `${labels[column] || column} ↑`],
                      [`${column}_desc`, `${labels[column] || column} ↓`],
                    ] as [string, string][],
                ),
              ],
              false,
            )}
            <button className="primary" type="submit">
              Áp dụng bộ lọc
            </button>
          </div>
        </div>
      </div>
    </form>
  );
}
