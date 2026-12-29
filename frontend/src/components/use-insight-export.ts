"use client";
import { useState } from "react";
import { saveBlob } from "@/lib/chart-export";
import { csv } from "@/lib/format";
import {
  type InsightScope,
  insightRunQuery,
  type InsightView,
} from "@/lib/insights-scope";
import type { Row } from "@/lib/types";
import { flatRow } from "./insight-format";
import type { Insight } from "./insight-types";

export const PAGE_ROWS = 50;
const MAX_ROWS = 50_000;
const TIMEOUT_MS = 120_000;

const saveCsv = (rows: Row[], name: string) =>
  saveBlob(new Blob([csv(rows)], { type: "text/csv;charset=utf-8" }), name);

export const exportPage = (kind: InsightView, rows: Insight[], page: number) =>
  saveCsv(rows.map(flatRow), `insights-${kind}-page-${page}.csv`);

type Request = {
  kind: InsightView;
  runId: string;
  scope: InsightScope;
  sort: string;
  total: number;
};

async function fetchAll(
  { kind, runId, scope, sort, total }: Request,
  signal: AbortSignal,
) {
  if (total > MAX_ROWS) throw Error("Quá 50.000 dòng, hãy thu hẹp bộ lọc");
  const params = insightRunQuery(runId, kind, scope);
  params.set("sort", sort);
  const rows: Row[] = [];
  for (let page = 1; page <= Math.ceil(total / PAGE_ROWS); page++) {
    params.set("page", String(page));
    const response = await fetch(`/api/insights/${kind}?${params}`, { signal });
    const body = await response.json();
    if (!response.ok || body.run_id !== runId || body.count !== total)
      throw Error("Run thay đổi hoặc không xuất được dữ liệu");
    rows.push(...body.rows.map(flatRow));
  }
  return rows;
}

/** Exports every page of the current filter as one CSV file. */
export function useInsightExport() {
  const [exporting, setExporting] = useState(false);
  const [exportError, setExportError] = useState("");
  const exportAll = async (request: Request) => {
    setExporting(true);
    setExportError("");
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), TIMEOUT_MS);
    try {
      saveCsv(
        await fetchAll(request, controller.signal),
        `insights-${request.kind}-all.csv`,
      );
    } catch (e) {
      setExportError(
        e instanceof Error ? e.message : "Không xuất được phạm vi",
      );
    } finally {
      clearTimeout(timer);
      setExporting(false);
    }
  };
  return { exporting, exportError, exportAll };
}
