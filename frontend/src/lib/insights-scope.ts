export const insightViews = [
  "alerts",
  "segments",
  "forecasts",
  "evaluation",
] as const;
export type InsightView = (typeof insightViews)[number];
export const defaultInsightScope = {
  start: "2026-11-01",
  end: "2026-11-30",
  mcc: "",
  merchant: "",
  severity: "",
};
export type InsightScope = typeof defaultInsightScope;

export function readInsightScope(params: Pick<URLSearchParams, "get">) {
  const raw = params.get("view");
  const view = insightViews.find((item) => item === raw) || "alerts";
  const page = Number(params.get("page"));
  return {
    view,
    scope: {
      start: params.get("start") || defaultInsightScope.start,
      end: params.get("end") || defaultInsightScope.end,
      mcc: params.get("mcc_code") || "",
      merchant: params.get("merchant_id") || "",
      severity: params.get("severity") || "",
    },
    page: Number.isInteger(page) && page >= 1 && page <= 2000 ? page : 1,
    sort: params.get("sort") || "date",
  };
}

export function insightQuery(scope: InsightScope) {
  return {
    start: scope.start,
    end: scope.end,
    mcc_code: scope.mcc,
    merchant_id: scope.merchant,
    severity: scope.severity,
  };
}
