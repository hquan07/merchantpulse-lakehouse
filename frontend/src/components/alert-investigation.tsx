"use client";
import { useEffect, useState, useRef } from "react";
import Link from "next/link";
import { Chart } from "./charts";
import type { Insight } from "./insight-types";
import {
  workflow,
  labels,
  nextStatus,
  failure,
  type Entry,
  type Status,
} from "./workflow";
import type { Row } from "@/lib/types";
import { useCanOperate } from "./auth-gate";
export function AlertInvestigation({
  alert,
  runId,
  onClose,
}: {
  alert: Insight;
  runId: string;
  onClose: () => void;
}) {
  const canOperate = useCanOperate();
  const dialog = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    dialog.current?.showModal();
    const node = dialog.current;
    return () => node?.close();
  }, []);
  const [series, setSeries] = useState<Row[]>([]),
    [status, setStatus] = useState<Status>("new"),
    [owner, setOwner] = useState(""),
    [note, setNote] = useState(""),
    [reason, setReason] = useState(""),
    [message, setMessage] = useState(""),
    [entries, setEntries] = useState<Entry[]>([]),
    [ready, setReady] = useState(false),
    [saving, setSaving] = useState(false),
    [reload, setReload] = useState(0);
  const token = useRef({ payload: "", id: "" });
  const key = alert.incident_id,
    sourceRun = alert.run_id || runId;
  const current = entries[0]?.status || "new";
  const required =
    current !== status && (current === "resolved" || status === "resolved");
  useEffect(() => {
    let active = true;
    if (!key) return;
    workflow<{ history: Entry[] }>("cases?id=" + encodeURIComponent(key))
      .then(({ history }) => {
        if (!active) return;
        setEntries(history);
        setOwner(history[0]?.owner || "");
        setNote(history[0]?.note || "");
        setStatus(history[0]?.status || "new");
        setReady(true);
        setReason("");
        setMessage("");
      })
      .catch((e) => {
        if (active) setMessage(failure(e));
      });
    return () => {
      active = false;
    };
  }, [key, reload]);
  useEffect(() => {
    if (!sourceRun) return;
    const c = new AbortController();
    fetch(`/api/merchant/${alert.merchant_id}/insights?run_id=${sourceRun}`, {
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
    return () => c.abort();
  }, [alert.merchant_id, sourceRun]);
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
      <p>
        {alert.source || (alert.reason?.startsWith("POS_") ? "POS" : "ML")} ·{" "}
        {alert.severity} ·{" "}
        {alert.rule_version
          ? "Ngưỡng v" +
            alert.rule_version +
            " · " +
            alert.threshold +
            " " +
            alert.unit
          : "Run " + sourceRun}
      </p>
      <Link
        target="_blank"
        rel="noopener"
        href={`/merchants/${alert.merchant_id}`}
      >
        Mở hồ sơ merchant ↗
      </Link>
      {" · "}
      <Link
        target="_blank"
        rel="noopener"
        href={`/pos-reconciliation?merchant_id=${encodeURIComponent(alert.merchant_id)}&start=${alert.data_date}&end=${alert.data_date}`}
      >
        Đối soát POS ↗
      </Link>
      {series.length > 0 && (
        <Chart
          title="Lịch sử cảnh báo"
          showTitle
          rows={series}
          x="data_date"
          series={["revenue", "revenue_baseline", "anomaly_revenue"]}
        />
      )}
      {!key && <p role="alert">Không có mã sự kiện, chỉ xem bằng chứng.</p>}
      {!canOperate && (
        <p className="scope-note">
          Bạn có quyền chỉ xem. Cần quyền vận hành để nhận xử lý, đổi trạng thái
          hoặc lưu ghi chú.
        </p>
      )}
      <form
        onSubmit={async (e) => {
          e.preventDefault();
          if (!canOperate || !ready || saving) return;
          const data = {
            id: key,
            version: entries[0]?.version || 0,
            run_id: sourceRun,
            status,
            owner,
            note,
            reason,
          };
          const payload = JSON.stringify(data);
          if (token.current.payload !== payload)
            token.current = { payload, id: crypto.randomUUID() };
          setSaving(true);
          try {
            const entry = await workflow<Entry>("cases", {
              ...data,
              request_id: token.current.id,
            });
            setEntries([entry, ...entries]);
            setStatus(entry.status);
            setReason("");
            setMessage("Đã lưu xử lý.");
            window.dispatchEvent(new Event("mp-cases"));
          } catch (err) {
            setMessage(failure(err));
          } finally {
            setSaving(false);
          }
        }}
      >
        <label>
          Người phụ trách
          <input
            required
            maxLength={100}
            value={owner}
            disabled={!ready || saving}
            readOnly={!canOperate}
            onChange={(e) => setOwner(e.target.value)}
          />
        </label>
        <label>
          Trạng thái
          <select
            value={status}
            disabled={!canOperate || !ready || saving}
            onChange={(e) => setStatus(e.target.value as Status)}
          >
            <option value={current}>{labels[current]}</option>
            {canOperate && (
              <option value={nextStatus[current]}>
                {current === "resolved"
                  ? "Mở lại điều tra"
                  : labels[nextStatus[current]]}
              </option>
            )}
          </select>
        </label>
        {canOperate && current === "new" && (
          <button
            type="button"
            disabled={!ready || saving}
            onClick={() => setStatus("acknowledged")}
          >
            Nhận xử lý
          </button>
        )}
        <label>
          Ghi chú
          <textarea
            disabled={!ready || saving}
            readOnly={!canOperate}
            value={note}
            maxLength={4000}
            onChange={(e) => setNote(e.target.value)}
          />
        </label>
        {canOperate && required && (
          <label>
            Lý do {status === "resolved" ? "đóng" : "mở lại"}
            <input
              required
              value={reason}
              maxLength={500}
              onChange={(e) => setReason(e.target.value)}
            />
          </label>
        )}
        {canOperate && (
          <button disabled={!ready || saving} type="submit">
            {saving ? "Đang lưu…" : "Lưu xử lý"}
          </button>
        )}
        <button
          type="button"
          disabled={saving}
          onClick={() => {
            setReady(false);
            setReload((x) => x + 1);
          }}
        >
          Tải lại hồ sơ
        </button>
      </form>
      <p role="status">{message}</p>
      <h3>Lịch sử xử lý · {entries.length}</h3>
      <ol className="case-journal">
        {entries.map((r) => (
          <li key={r.version}>
            {new Date(r.at).toLocaleString("vi-VN")} ·{" "}
            {r.actor || "Không rõ người thao tác"}
            {" · "}phụ trách {r.owner || "chưa nhận"} ·{" "}
            {r.previous ? labels[r.previous] : "Khởi tạo"} → {labels[r.status]}
            <br />
            {r.reason} {r.note}
          </li>
        ))}
      </ol>
    </dialog>
  );
}
