"use client";
import { useRouter, useSearchParams } from "next/navigation";
import { routes } from "@/lib/screens";
import type { Tab } from "@/lib/types";
export function AnalyticsSource({
  tab,
  source,
}: {
  tab: Tab;
  source: "batch" | "cdc";
}) {
  const router = useRouter(),
    search = useSearchParams();
  return (
    <div className="analytics-source">
      <label>
        Nguồn phân tích
        <select
          aria-label="Nguồn phân tích"
          value={source}
          onChange={(event) => {
            const next = new URLSearchParams(search.toString());
            for (const key of [
              "source",
              "window_minutes",
              "merchant_id",
              "store_id",
              "live_refresh",
              "cdc_sort",
              "cdc_page",
            ])
              next.delete(key);
            next.set("page", "1");
            if (event.target.value === "cdc") {
              next.set("source", "cdc");
              next.set("window_minutes", "15");
            }
            router.push(`${routes[tab]}?${next}`, { scroll: false });
          }}
        >
          <option value="batch">Batch Gold</option>
          <option value="cdc">CDC gần realtime</option>
        </select>
      </label>
      <span>
        {source === "cdc"
          ? "Phân tích giao dịch sau cutover trong cửa sổ gần nhất"
          : "Phân tích dữ liệu Gold theo kỳ báo cáo"}
      </span>
    </div>
  );
}
