export const insightViews = [
  "alerts",
  "segments",
  "forecasts",
  "evaluation",
] as const;
export type InsightView = (typeof insightViews)[number];
export type InsightScope = {
  start: string;
  end: string;
  mcc: string;
  merchant: string;
  severity: string;
};
// Mặc định là tháng của ngày mới nhất trong run đang công bố.
export function defaultInsightScope(dataDate?: string): InsightScope {
  return {
    start: dataDate ? dataDate.slice(0, 8) + "01" : "",
    end: dataDate || "",
    mcc: "",
    merchant: "",
    severity: "",
  };
}

export function readInsightScope(
  params: Pick<URLSearchParams, "get">,
  defaults: InsightScope,
) {
  const raw = params.get("view");
  const view = insightViews.find((item) => item === raw) || "alerts";
  const page = Number(params.get("page"));
  return {
    view,
    scope: {
      start: params.get("start") || defaults.start,
      end: params.get("end") || defaults.end,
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
