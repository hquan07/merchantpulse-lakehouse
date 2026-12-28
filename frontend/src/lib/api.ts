import { useEffect, useState } from "react";
export const AUTH_REQUIRED = "mp-auth-required";
export function checkSession(response: Response) {
  if (response.status === 401) window.dispatchEvent(new Event(AUTH_REQUIRED));
  return response;
}
export async function get<T>(path: string, signal?: AbortSignal): Promise<T> {
  const response = checkSession(
    await fetch(path, { signal, cache: "no-store" }),
  );
  let body;
  try {
    body = await response.json();
  } catch {
    throw new Error("API chưa sẵn sàng hoặc phản hồi không hợp lệ.");
  }
  if (!response.ok)
    throw new Error(
      body.error || `Không tải được dữ liệu (${response.status})`,
    );
  if (!body || typeof body !== "object")
    throw new Error("API trả dữ liệu không hợp lệ.");
  const analytics = path.startsWith("/api/dashboard/realtime/analytics");
  const required = analytics
    ? ["chart", "merchants", "stores", "metadata"]
    : path.startsWith("/api/metadata")
      ? ["periods", "mcc", "provinces", "areas", "statuses", "freshness"]
      : path.startsWith("/api/dashboard/realtime")
        ? ["status", "generated_at", "window_minutes", "scope"]
        : path.startsWith("/api/dashboard/")
          ? ["summary", "rows", "count", "freshness"]
          : path.startsWith("/api/merchant/") &&
              !path.split("?")[0].endsWith("/insights")
            ? ["profile", "recommendations", "coverage", "freshness"]
            : [];
  if (path === "/api/freshness/batch") {
    const coverage = body.coverage;
    if (
      !["complete", "partial", "unavailable"].includes(body.status) ||
      !Array.isArray(body.freshness) ||
      !coverage ||
      !Number.isFinite(Date.parse(body.checked_at)) ||
      !Number.isSafeInteger(coverage.complete_days) ||
      coverage.complete_days < 0 ||
      !Number.isSafeInteger(coverage.reported_days) ||
      coverage.reported_days < coverage.complete_days ||
      (coverage.expected_days !== null &&
        (!Number.isSafeInteger(coverage.expected_days) ||
          coverage.expected_days < coverage.reported_days))
    )
      throw new Error("API độ mới dữ liệu batch trả contract không hợp lệ.");
  } else if (analytics) {
    if (
      !["fresh", "stale", "unavailable"].includes(body.status) ||
      required.some((key) => !Array.isArray(body[key])) ||
      (body.status === "unavailable"
        ? body.summary !== null
        : !body.summary ||
          typeof body.summary.revenue !== "string" ||
          body.chart.length !== body.window_minutes)
    )
      throw new Error("API phân tích CDC trả contract không hợp lệ.");
  } else if (path.startsWith("/api/dashboard/realtime")) {
    if (required.some((key) => body[key] === undefined))
      throw new Error("API realtime trả dữ liệu thiếu trường bắt buộc.");
    if (
      !["fresh", "stale", "unavailable"].includes(body.status) ||
      (body.status === "unavailable" && body.data !== null) ||
      (body.status !== "unavailable" &&
        (!body.data ||
          typeof body.data.amount_total !== "string" ||
          !/^\d+(?:\.\d+)?$/.test(body.data.amount_total) ||
          ["transaction_count", "success_count", "failed_count"].some(
            (key) =>
              !Number.isSafeInteger(body.data[key]) || body.data[key] < 0,
          )))
    )
      throw new Error("API realtime trả contract không hợp lệ.");
    if (
      body.series_status === "available" &&
      (!Array.isArray(body.series) ||
        ![5, 15, 60].includes(body.window_minutes) ||
        body.series.length !== body.window_minutes ||
        body.series.some(
          (point: Record<string, unknown>) =>
            !point ||
            typeof point.bucket_start !== "string" ||
            !Number.isFinite(Date.parse(point.bucket_start)) ||
            typeof point.bucket_end !== "string" ||
            !Number.isFinite(Date.parse(point.bucket_end)) ||
            typeof point.amount_total !== "string" ||
            !/^\d+\.\d{2}$/.test(point.amount_total) ||
            ["transaction_count", "success_count", "failed_count"].some(
              (key) =>
                !Number.isSafeInteger(point[key]) || (point[key] as number) < 0,
            ),
        ))
    )
      throw new Error("API realtime trả chuỗi thời gian không hợp lệ.");
  } else if (required.some((key) => !Array.isArray(body[key]))) {
    throw new Error("API trả dữ liệu thiếu trường bắt buộc.");
  }
  return body as T;
}
// Filter options are reusable across tabs. Business/CDC responses stay uncached here.
const METADATA_TTL_MS = 60_000;
let metadata: { data: unknown; storedAt: number } | undefined;
function cachedMetadata(path: string | null) {
  return path === "/api/metadata" &&
    metadata &&
    Date.now() - metadata.storedAt < METADATA_TTL_MS
    ? metadata.data
    : undefined;
}
// A zero-delay abort lets React Strict Mode cleanup/setup reuse the same request.
type Flight = {
  controller: AbortController;
  promise: Promise<unknown>;
  subscribers: number;
  settled: boolean;
  abortTimer?: ReturnType<typeof setTimeout>;
};
const flights = new Map<string, Flight>();
function subscribe(path: string, identity: string, refresh: number) {
  const cached = refresh === 0 ? cachedMetadata(path) : undefined;
  if (cached !== undefined)
    return { promise: Promise.resolve(cached), release() {} };
  let flight = flights.get(identity);
  if (!flight) {
    const controller = new AbortController();
    flight = {
      controller,
      subscribers: 0,
      settled: false,
      promise: Promise.resolve(),
    };
    const current = flight;
    current.promise = get<unknown>(path, controller.signal)
      .then((data) => {
        if (path === "/api/metadata" && !controller.signal.aborted)
          metadata = { data, storedAt: Date.now() };
        return data;
      })
      .finally(() => {
        current.settled = true;
        if (flights.get(identity) === current) flights.delete(identity);
      });
    flights.set(identity, current);
  }
  const current = flight;
  if (current.abortTimer !== undefined) clearTimeout(current.abortTimer);
  current.subscribers++;
  return {
    promise: current.promise,
    release() {
      current.subscribers--;
      if (current.subscribers === 0 && !current.settled) {
        current.abortTimer = setTimeout(() => {
          if (current.subscribers === 0 && !current.settled) {
            if (flights.get(identity) === current) flights.delete(identity);
            current.controller.abort();
          }
        }, 0);
      }
    },
  };
}
export function useQuery<T>(path: string | null, refresh = 0) {
  const identity = JSON.stringify([path, refresh]);
  const [state, setState] = useState<{
    identity: string;
    data?: T;
    error?: string;
  }>(() => {
    const cached = cachedMetadata(path);
    return cached === undefined
      ? { identity: "" }
      : { identity, data: cached as T };
  });
  useEffect(() => {
    if (!path) return;
    const subscription = subscribe(path, identity, refresh);
    let active = true;
    subscription.promise
      .then((data) => {
        if (active) setState({ identity, data: data as T });
      })
      .catch((error) => {
        if (active) setState({ identity, error: String(error.message) });
      });
    return () => {
      active = false;
      subscription.release();
    };
  }, [path, identity, refresh]);
  return state.identity === identity
    ? { ...state, loading: false }
    : {
        data:
          path === "/api/metadata"
            ? ((cachedMetadata(path) ??
                (JSON.parse(state.identity || "[]")[0] === path
                  ? state.data
                  : undefined)) as T | undefined)
            : undefined,
        error: undefined,
        loading: Boolean(path),
      };
}
