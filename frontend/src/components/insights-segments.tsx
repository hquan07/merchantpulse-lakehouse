"use client";
import { Layers3 } from "lucide-react";
import { Chart } from "./charts";
import { ClusterProfiles } from "./insight-details";
import { clusterColor, number } from "./insight-format";
import type { InsightResult } from "./insight-types";

export function SegmentOverview({
  groups,
}: {
  groups: NonNullable<InsightResult["segmentation"]>["groups"];
}) {
  return (
    <>
      <section className="panel">
        <div className="panel-heading">
          <h2>
            <Layers3 size={17} /> Quy mô nhóm tại snapshot
          </h2>
          <span className="insights-caption">
            Toàn bộ merchant đủ điều kiện
          </span>
        </div>
        <div className="insights-clusters">
          {groups.map((group) => (
            <article
              key={group.cluster_id}
              style={{ borderTopColor: clusterColor(group.cluster_id) }}
            >
              <span className="insights-caption">
                Nhóm {group.cluster_id + 1}
              </span>
              <h3>{group.label.replace(/ \(nhóm \d+\)$/, "")}</h3>
              <strong>
                {number(group.size)} <small>merchant</small>
              </strong>
            </article>
          ))}
        </div>
      </section>
      <ClusterProfiles groups={groups} />

      <Chart
        bar
        showTitle
        title="Đóng góp doanh thu 30 ngày trước"
        rows={groups.map((g) => ({
          group: `Nhóm ${g.cluster_id + 1}`,
          revenue_total: g.revenue_total || null,
        }))}
        x="group"
        series={["revenue_total"]}
        labelOverrides={{ revenue_total: "Doanh thu" }}
      />
    </>
  );
}
