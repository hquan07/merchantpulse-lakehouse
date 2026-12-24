import { checkSession } from "@/lib/api";
import type { Insight } from "./insight-types";

export const labels = {
  new: "Mới",
  acknowledged: "Đã xác nhận",
  investigating: "Đang điều tra",
  resolved: "Đã xử lý",
};
export type Status = keyof typeof labels;
export const nextStatus: Record<Status, Status> = {
  new: "acknowledged",
  acknowledged: "investigating",
  investigating: "resolved",
  resolved: "investigating",
};
export type Entry = {
  id: string;
  version: number;
  owner: string;
  actor?: string | null;
  note: string;
  reason: string;
  status: Status;
  previous: Status | null;
  at: string;
  alert: Insight;
};
export async function workflow<T>(path: string, body?: object): Promise<T> {
  const response = await fetch("/api/workflow/" + path, {
    cache: "no-store",
    signal: AbortSignal.timeout(15000),
    ...(body
      ? {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(body),
        }
      : {}),
  });
  checkSession(response);
  const data = await response.json();
  if (!response.ok) throw Error(data.error || "Không đọc được hồ sơ xử lý.");
  return data;
}

export function failure(error: unknown) {
  return error instanceof Error &&
    !(error instanceof DOMException) &&
    !(error instanceof TypeError)
    ? error.message
    : "Chưa xác nhận kết quả. Thử lại với cùng nội dung để tránh ghi trùng.";
}
