"use client";
import { useEffect, useState } from "react";
import { get } from "@/lib/api";
import type { InsightView } from "@/lib/insights-scope";
import type { InsightResult } from "./insight-types";

type RequestScope = {
  kind: InsightView;
  severity: string;
  mcc: string;
  start: string;
  end: string;
  page: number;
  merchantId?: string;
  refresh: number;
  sort: string;
  merchant: string;
};
type State = {
  identity: string;
  metadata?: InsightResult;
  data?: InsightResult;
  error?: string;
};

export function useInsightReport({
  kind,
  severity,
  mcc,
  start,
  end,
  page,
  merchantId,
  refresh,
  sort,
  merchant,
}: RequestScope) {
  const identity = JSON.stringify([
    kind,
    severity,
    mcc,
    start,
    end,
    page,
    merchantId,
    refresh,
    sort,
    merchant,
  ]);
  const [state, setState] = useState<State>({ identity: "" });
  useEffect(() => {
    const controller = new AbortController();
    async function load() {
      try {
        const meta = await get<InsightResult>(
          "/api/insights/metadata",
          controller.signal,
        );
        if (controller.signal.aborted) return;
        if (!meta.run_id) {
          setState({ identity, metadata: meta, data: { ...meta, view: kind } });
          return;
        }
        setState({ identity, metadata: meta });
        const params = new URLSearchParams({
          run_id: meta.run_id,
          page: String(page),
          sort,
        });
        if (!merchantId && kind !== "evaluation") {
          params.set("start", start);
          params.set("end", end);
          if (severity && kind === "alerts") params.set("severity", severity);
          if (mcc) params.set("mcc_code", mcc);
          if (merchant && kind !== "forecasts")
            params.set("merchant_id", merchant);
        }
        const path = merchantId
          ? `/api/merchant/${encodeURIComponent(merchantId)}/insights`
          : `/api/insights/${kind}`;
        const data = await get<InsightResult>(
          `${path}?${params}`,
          controller.signal,
        );
        if (!controller.signal.aborted)
          setState({ identity, metadata: meta, data: { ...data, view: kind } });
      } catch (error) {
        if (!controller.signal.aborted)
          setState({
            identity,
            error:
              error instanceof Error ? error.message : "Không tải được insight",
          });
      }
    }
    void load();
    return () => controller.abort();
  }, [
    identity,
    kind,
    severity,
    mcc,
    start,
    end,
    page,
    merchantId,
    refresh,
    sort,
    merchant,
  ]);
  return state.identity === identity ? state : { identity };
}
