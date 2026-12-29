"use client";
import { useEffect, useState } from "react";
import {
  type InsightScope,
  insightRunQuery,
  type InsightView,
} from "@/lib/insights-scope";
import type { Row } from "@/lib/types";
import type { Insight } from "./insight-types";

/** Whole-filter data behind the charts: every segment, or the number of alerted merchants per day. */
export function useInsightCohort({
  runId,
  merchantId,
  kind,
  scope: { start, end, mcc, merchant, severity },
  refresh,
}: {
  runId?: string;
  merchantId?: string;
  kind: InsightView;
  scope: InsightScope;
  refresh: number;
}) {
  const key = JSON.stringify([
    refresh,
    kind,
    runId,
    mcc,
    merchant,
    start,
    end,
    severity,
  ]);
  const [cohort, setCohort] = useState<{ key: string; rows: Insight[] }>();
  const [trend, setTrend] = useState<{ key: string; rows: Row[] }>();
  const [error, setError] = useState("");
  useEffect(() => {
    if (!runId || merchantId || !["segments", "alerts"].includes(kind)) return;
    const controller = new AbortController();
    const params = insightRunQuery(runId, kind, {
      start,
      end,
      mcc,
      merchant,
      severity,
    });
    const endpoint = kind === "segments" ? "segments-all" : "alert-trend";
    fetch(`/api/insights/${endpoint}?${params}`, { signal: controller.signal })
      .then(async (response) => {
        const body = await response.json();
        if (!response.ok || body.status === "unavailable")
          throw Error(body.error || "Không tải được toàn bộ phạm vi");
        return body;
      })
      .then((body) => {
        if (controller.signal.aborted) return;
        if (kind === "segments") setCohort({ key, rows: body.rows });
        else setTrend({ key, rows: body.rows });
      })
      .catch((e) => {
        if (controller.signal.aborted) return;
        setCohort(undefined);
        setTrend(undefined);
        setError(e.message);
      });
    return () => controller.abort();
  }, [runId, merchantId, kind, mcc, merchant, start, end, severity, key]);
  return {
    cohort: cohort?.key === key ? cohort.rows : [],
    alertTrend: trend?.key === key ? trend.rows : [],
    error,
  };
}
