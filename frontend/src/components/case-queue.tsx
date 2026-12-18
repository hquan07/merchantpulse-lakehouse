"use client";
import { useEffect, useState } from "react";
import Link from "next/link";
type CaseAlert = {
  merchant_id: string;
  data_date: string;
  first_date?: string;
  reason?: string;
};
export function CaseQueue({
  runId,
  onOpen,
}: {
  runId: string;
  onOpen: (alert: CaseAlert) => void;
}) {
  const [cases, setCases] = useState<
    { key: string; status: string; alert: CaseAlert }[]
  >([]);
  const [error, setError] = useState("");
  useEffect(() => {
    const read = () => {
      try {
        const rows = [];
        const prefix = `mp-case-${runId}-`;
        for (let i = 0; i < localStorage.length; i++) {
          const key = localStorage.key(i)!;
          if (!key.startsWith(prefix)) continue;
          const value = JSON.parse(localStorage.getItem(key) || "null");
          if (!value || !["Đang xử lý", "Đã xác nhận"].includes(value.status))
            continue;
          const match = key
            .slice(prefix.length)
            .match(/^(.*)-(\d{4}-\d{2}-\d{2})-(.*)$/);
          const alert =
            value.alert ||
            (match
              ? {
                  merchant_id: match[1],
                  data_date: match[2],
                  first_date: match[2],
                  reason: match[3],
                }
              : null);
          if (alert) rows.push({ key, status: value.status, alert });
        }
        setCases(rows);
      } catch {
        setError("Không đọc được xử lý cá nhân.");
      }
    };
    const timer = setTimeout(read, 0);
    window.addEventListener("mp-cases", read);
    window.addEventListener("storage", read);
    return () => {
      clearTimeout(timer);
      window.removeEventListener("mp-cases", read);
      window.removeEventListener("storage", read);
    };
  }, [runId]);
  return (
    <details className="panel case-queue">
      <summary>Cảnh báo đang xử lý · {cases.length}</summary>
      <p className="scope-note">
        Chỉ lưu trên trình duyệt này · các sự kiện thuộc run hiện tại, gồm Đã
        xác nhận và Đang xử lý.
      </p>
      {error && <p role="alert">{error}</p>}
      {cases.length ? (
        <ul>
          {cases.map((item) => (
            <li key={item.key}>
              <Link
                href={`/merchants/${encodeURIComponent(item.alert.merchant_id)}`}
              >
                {item.alert.merchant_id}
              </Link>{" "}
              · {item.alert.data_date} · {item.status}{" "}
              <button onClick={() => onOpen(item.alert)}>
                Tiếp tục điều tra
              </button>
            </li>
          ))}
        </ul>
      ) : (
        <p className="empty">
          Chưa có cảnh báo đang xử lý được lưu trong run này.
        </p>
      )}
    </details>
  );
}
