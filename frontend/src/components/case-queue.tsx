"use client";
import { useEffect, useState } from "react";
import type { Insight } from "./insight-types";
import { workflow, labels, failure, type Entry } from "./workflow";
import { Thresholds } from "./thresholds";
import { useCanOperate } from "./auth-gate";

export function CaseQueue({
  runId,
  range,
  onOpen,
}: {
  runId: string;
  range: { start: string; end: string };
  onOpen: (alert: Insight) => void;
}) {
  const canOperate = useCanOperate();
  const [rows, setRows] = useState<Entry[]>([]),
    [filter, setFilter] = useState(""),
    [error, setError] = useState("");
  useEffect(() => {
    let active = true,
      seq = 0;
    const read = async () => {
      const call = ++seq;
      try {
        const data = await workflow<{ rows: Entry[] }>("cases");
        if (active && call === seq) {
          setRows(data.rows);
          setError("");
        }
      } catch (err) {
        if (active && call === seq) setError(failure(err));
      }
    };
    void read();
    window.addEventListener("mp-cases", read);
    window.addEventListener("focus", read);
    return () => {
      active = false;
      window.removeEventListener("mp-cases", read);
      window.removeEventListener("focus", read);
    };
  }, [runId]);
  const visible = rows.filter((r) => !filter || r.status === filter);
  return (
    <details className="panel case-queue">
      <summary>Hồ sơ xử lý · {rows.length}</summary>
      <p className="scope-note">
        Các hồ sơ đã lưu trên máy chủ local, gồm cả phiên bản cũ. Cảnh báo hạ
        tầng được theo dõi riêng trong Monitoring.
      </p>
      <label>
        Trạng thái hồ sơ{" "}
        <select value={filter} onChange={(e) => setFilter(e.target.value)}>
          <option value="">Tất cả</option>
          {Object.entries(labels).map(([k, v]) => (
            <option key={k} value={k}>
              {v}
            </option>
          ))}
        </select>
      </label>
      {error && <p role="alert">{error}</p>}
      <ul>
        {visible.map((r) => (
          <li key={r.id}>
            <strong>
              {r.alert.merchant_id} · {r.alert.source}
            </strong>
            {r.alert.data_date} · {r.alert.reason} · {r.alert.severity} ·{" "}
            {labels[r.status]} · {r.owner || "Chưa nhận"}
            {r.alert.run_id && r.alert.run_id !== runId ? " · Run cũ" : ""}
            <button onClick={() => onOpen(r.alert)}>
              {canOperate ? "Tiếp tục điều tra" : "Xem hồ sơ"}
            </button>
          </li>
        ))}
      </ul>
      {!visible.length && !error && <p>Chưa có hồ sơ phù hợp.</p>}
      <Thresholds range={range} />
    </details>
  );
}
