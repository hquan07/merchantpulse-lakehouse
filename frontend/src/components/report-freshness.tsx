import type { Report, Tab } from "@/lib/types";

export function ReportFreshness({ data, tab }: { data: Report; tab: Tab }) {
  const relevant: Record<Tab, string[]> = {
    overview: ["rpt_store_daily"],
    sales: ["rpt_store_daily", "rpt_store_period"],
    merchant: ["rpt_merchant_rank_mcc", "mart_merchant_360"],
    region: ["rpt_region_period"],
    pos: ["rpt_pos_recon_daily"],
  };
  const current = data.freshness.filter((r) =>
    relevant[tab].includes(r.table_name),
  );
  return (
    <details className="freshness">
      <summary>
        <span className="status-dot" />
        Gold last updated:{" "}
        {current
          .map((r) => r.gold_updated_at)
          .filter(Boolean)
          .sort()
          .at(-1) || "Chưa có snapshot"}
        <span>
          {" "}
          · cob_dt {String(data.summary[0]?.data_cob_dt || "—")} · Báo cáo tới{" "}
          {data.filters.end}
        </span>
      </summary>
      <div className="freshness-grid">
        {data.freshness.map((r) => (
          <p key={r.table_name}>
            <b>{r.table_name}</b>
            <br />
            {r.gold_updated_at || "Chưa có snapshot"}
          </p>
        ))}
      </div>
      <p>
        Thời điểm commit Iceberg khác ngày báo cáo. Các bảng không có
        transaction chung.
      </p>
    </details>
  );
}
