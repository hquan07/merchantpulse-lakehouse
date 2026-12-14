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
export function useQuery<T>(path: string | null, refresh = 0) {
  const identity = `${path}:${refresh}`;
  const [state, setState] = useState<{
    identity: string;
    data?: T;
    error?: string;
  }>({ identity: "" });
  useEffect(() => {
    if (!path) return;
    const controller = new AbortController();
    let active = true;
    get<T>(path, controller.signal)
      .then((data) => {
        if (active) setState({ identity, data });
      })
      .catch((error) => {
        if (active && !controller.signal.aborted)
          setState({ identity, error: String(error.message) });
      });
    return () => {
      active = false;
      controller.abort();
    };
  }, [path, identity]);
  return state.identity === identity
    ? { ...state, loading: false }
    : { data: undefined, error: undefined, loading: Boolean(path) };
}
