import { useEffect, useState } from "react";
export async function get<T>(path: string, signal?: AbortSignal): Promise<T> {
  const response = await fetch(path, { signal, cache: "no-store" });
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
  const required = path.startsWith("/api/metadata")
    ? ["periods", "mcc", "provinces", "areas", "statuses", "freshness"]
    : path.startsWith("/api/dashboard/")
      ? ["summary", "rows", "count", "freshness"]
      : path.startsWith("/api/merchant/")
        ? ["profile", "recommendations", "coverage", "freshness"]
        : [];
  if (required.some((key) => !Array.isArray(body[key])))
    throw new Error("API trả dữ liệu thiếu trường bắt buộc.");
  return body as T;
}
// Only in-flight requests are shared. Completed business responses are not cached here.
// A zero-delay abort lets React Strict Mode cleanup/setup reuse the same request.
type Flight = {
  controller: AbortController;
  promise: Promise<unknown>;
  subscribers: number;
  settled: boolean;
  abortTimer?: ReturnType<typeof setTimeout>;
};
const flights = new Map<string, Flight>();
function subscribe(path: string, identity: string) {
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
    current.promise = get<unknown>(path, controller.signal).finally(() => {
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
  }>({ identity: "" });
  useEffect(() => {
    if (!path) return;
    const subscription = subscribe(path, identity);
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
  }, [path, identity]);
  return state.identity === identity
    ? { ...state, loading: false }
    : { data: undefined, error: undefined, loading: Boolean(path) };
}
