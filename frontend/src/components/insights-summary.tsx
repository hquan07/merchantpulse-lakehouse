"use client";
import { ChevronRight } from "lucide-react";
import Link from "next/link";
import { useEffect, useState } from "react";
import type { InsightResult } from "./insight-types";

/** Link from the report pages to the alerts of the latest published run. */
export function InsightsSummary() {
  const [data, setData] = useState<InsightResult>();
  useEffect(() => {
    const controller = new AbortController();
    fetch("/api/insights/metadata", { signal: controller.signal })
      .then((r) => r.json())
      .then(setData)
      .catch(() => {});
    return () => controller.abort();
  }, []);
  return (
    <Link
      className="insights-review-link"
      href="/insights?view=alerts"
      title={
        data?.data_date
          ? `Cảnh báo toàn bộ snapshot ${data.data_date}, độc lập với bộ lọc báo cáo`
          : "Xem cảnh báo merchant"
      }
    >
      <span>
        {data?.merchants_to_review === undefined
          ? "Xem Phân tích merchant"
          : `${data.merchants_to_review.toLocaleString("vi-VN")} merchant cần kiểm tra`}
        {data?.data_date && <small> · Snapshot {data.data_date}</small>}
      </span>
      <ChevronRight size={16} aria-hidden="true" />
    </Link>
  );
}
