"use client";
import { useEffect, useState, useRef } from "react";
import Link from "next/link";
import { Chart } from "./charts";
import type { Row } from "@/lib/types";
export function AlertInvestigation({
  alert,
  runId,
  onClose,
}: {
  alert: {
    merchant_id: string;
    data_date: string;
    first_date?: string;
    reason?: string;
    actual?: string;
    baseline?: number;
    transaction_support?: number;
  };
  runId: string;
  onClose: () => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    dialog.current?.showModal();
    const node = dialog.current;
    return () => node?.close();
  }, []);
  const [series, setSeries] = useState<Row[]>([]),
    [status, setStatus] = useState("Mới"),
    [owner, setOwner] = useState(""),
    [note, setNote] = useState(""),
    [message, setMessage] = useState("");
  const key = `mp-case-${runId}-${alert.merchant_id}-${alert.first_date || alert.data_date}-${alert.reason}`;
  useEffect(() => {
    const c = new AbortController();
    fetch(`/api/merchant/${alert.merchant_id}/insights?run_id=${runId}`, {
      signal: c.signal,
    })
      .then((r) => {
        if (!r.ok) throw Error();
        return r.json();
      })
      .then((b) => {
        if (b.status === "unavailable") throw Error();
        setSeries(b.rows?.[0]?.series || []);
      })
      .catch(() => {
        if (!c.signal.aborted) setMessage("Không tải được lịch sử merchant.");
      });
    const timer = setTimeout(() => {
      try {
        const saved = JSON.parse(localStorage.getItem(key) || "null");
        if (saved) {
          setStatus(saved.status);
          setOwner(saved.owner);
          setNote(saved.note);
        }
      } catch {
        setMessage("Không đọc được ghi chú đã lưu.");
      }
    }, 0);
    return () => {
      clearTimeout(timer);
      c.abort();
    };
  }, [key, alert.merchant_id, runId]);
  const actual = Number(alert.actual),
    base = Number(alert.baseline);
  return (
    <dialog
      ref={dialog}
      onCancel={(e) => {
        e.preventDefault();
        onClose();
      }}
      aria-label="Điều tra cảnh báo"
      className="investigation-panel"
      onKeyDown={(e) => {
        if (e.key === "Escape") onClose();
      }}
    >
      <button autoFocus onClick={onClose}>
        Đóng điều tra ×
      </button>
      <h2>
        {alert.merchant_id} · {alert.reason}
      </h2>
      <p>
        Ngày {alert.data_date} · {alert.transaction_support ?? "—"} giao dịch hỗ
        trợ
      </p>
      <p>
        Thực tế {alert.actual ?? "—"} · Tham chiếu {alert.baseline ?? "—"} · Mức
        lệch{" "}
        {Number.isFinite(actual) && base
          ? `${((actual / base - 1) * 100).toFixed(1)}%`
          : "Không xác định"}
      </p>
      <Link href={`/merchants/${alert.merchant_id}`}>Mở hồ sơ merchant →</Link>
      {series.length > 0 && (
        <Chart
          title="Lịch sử cảnh báo"
          showTitle
          rows={series}
          x="data_date"
          series={["revenue", "revenue_baseline", "anomaly_revenue"]}
        />
      )}
      <form
        onSubmit={(e) => {
          e.preventDefault();
          try {
            localStorage.setItem(
              key,
              JSON.stringify({
                alert,
                status,
                owner,
                note,
                updatedAt: new Date().toISOString(),
              }),
            );
            window.dispatchEvent(new Event("mp-cases"));
            setMessage("Đã lưu xử lý cá nhân.");
          } catch {
            setMessage("Không lưu được xử lý cá nhân.");
          }
        }}
      >
        <p>
          Xử lý cá nhân · chỉ lưu trên trình duyệt này, theo run và sự kiện.
        </p>
        <label>
          Trạng thái
          <select value={status} onChange={(e) => setStatus(e.target.value)}>
            {["Mới", "Đã xác nhận", "Đang xử lý", "Hoàn tất", "Bỏ qua"].map(
              (s) => (
                <option key={s}>{s}</option>
              ),
            )}
          </select>
        </label>
        <label>
          Người phụ trách
          <input
            value={owner}
            maxLength={100}
            onChange={(e) => setOwner(e.target.value)}
          />
        </label>
        <label>
          Ghi chú
          <textarea
            value={note}
            maxLength={4000}
            onChange={(e) => setNote(e.target.value)}
          />
        </label>
        <button type="submit">Lưu xử lý</button>
      </form>
      <p role="status">{message}</p>
    </dialog>
  );
}
