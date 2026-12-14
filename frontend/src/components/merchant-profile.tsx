"use client";
import Link from "next/link";
import { useState } from "react";
import { ArrowLeft, Lightbulb, RefreshCw } from "lucide-react";
import { useQuery } from "@/lib/api";
import type { Profile } from "@/lib/types";
import { MetricCard } from "./metric-dialog";
export function MerchantProfile({ merchantId }: { merchantId: string }) {
  const [refresh, setRefresh] = useState(0);
  const request = useQuery<Profile>(
    `/api/merchant/${encodeURIComponent(merchantId)}`,
    refresh,
  );
  const data = request.data;
  const row = data?.profile[0];
  return (
    <>
      <Link className="back-link" href="/merchants">
        <ArrowLeft size={15} /> Xếp hạng merchant
      </Link>
      <div className="page-heading">
        <div>
          <p className="eyebrow">MERCHANT 360</p>
          <h1>{row?.merchant_name || merchantId}</h1>
          <p>Hồ sơ kinh doanh và gợi ý sản phẩm</p>
        </div>
        <button onClick={() => setRefresh((r) => r + 1)}>
          <RefreshCw size={15} /> Tải lại hồ sơ
        </button>
      </div>
      {request.error ? (
        <div className="feedback error" role="alert">
          {request.error}
        </div>
      ) : request.loading ? (
        <p className="loading" role="status">
          Đang tải Merchant 360…
        </p>
      ) : !row ? (
        <p className="empty">Không có snapshot 360 cho merchant này.</p>
      ) : (
        <>
          <div className="panel profile-banner">
            <span className="avatar">
              {String(row.merchant_name).slice(0, 1)}
            </span>
            <div>
              <h2>{row.merchant_name}</h2>
              <p>
                {merchantId} · {row.mcc_name} · {row.size_tier} · Tỉnh{" "}
                {row.province_code}
              </p>
            </div>
            <span className="scope-pill">Snapshot {row.cob_dt}</span>
          </div>
          <p className="feedback">
            Snapshot mới nhất (as-is) · {row.cob_dt}. Hồ sơ độc lập với kỳ và bộ
            lọc của bảng xếp hạng.
          </p>
          {data!.coverage.some((c) => c.is_complete === false) && (
            <p className="feedback warning">
              Một số kỳ chưa đủ coverage; chỉ số so sánh không đủ điều kiện hiển
              thị “—”.
            </p>
          )}
          <div className="metric-grid metrics-profile">
            {[
              "revenue_30d",
              "txn_count_30d",
              "avg_ticket_30d",
              "revenue_15d",
              "revenue_15d_prev",
              "growth_15d",
              "revenue_mtd",
              "growth_mtd",
              "active_store_count",
              "pos_store_count",
              "net_settlement_30d",
              "fee_30d",
            ].map((k) => (
              <MetricCard
                key={k}
                metric={k}
                value={row[k]}
                scope={`Latest / ${row.cob_dt}`}
              />
            ))}
          </div>
          <section className="panel">
            <div className="panel-heading">
              <h2>
                <Lightbulb size={18} /> Gợi ý sản phẩm
              </h2>
              <span className="chart-tag">CÓ LÝ DO</span>
            </div>
            {data!.recommendations.length ? (
              <div className="recommendations">
                {data!.recommendations.map((r) => (
                  <article key={String(r.product_code)}>
                    <span className="eyebrow">{r.product_code}</span>
                    <p>{r.reason}</p>
                  </article>
                ))}
              </div>
            ) : (
              <p className="empty">Không có gợi ý sản phẩm ở snapshot này.</p>
            )}
          </section>
          <Link
            className="back-link"
            href={`/pos-reconciliation?merchant_id=${encodeURIComponent(merchantId)}&start=${String(row.cob_dt).slice(0, 7)}-01&end=${String(row.cob_dt)}`}
          >
            Xem đối soát POS của merchant →
          </Link>
        </>
      )}
    </>
  );
}
