"use client";
import Link from "next/link";
import { SortHeader } from "./sort-header";
import { sortState } from "@/lib/sorting";
import { format, csv } from "@/lib/format";
import { labels } from "@/lib/screens";
import type { Row, Tab } from "@/lib/types";
export function DataTable({
  rows,
  tab,
  title,
  page,
  total,
  onPage,
  onRegion,
  onPos,
  selected,
  sort,
  sortColumns,
  onSort,
}: {
  rows: Row[];
  tab: Tab;
  title: string;
  page: number;
  total: number;
  onPage: (page: number) => void;
  onRegion: (row: Row) => void;
  onPos: (id: string) => void;
  selected?: string;
  sort: string;
  sortColumns: string[];
  onSort: (column: string, direction: "asc" | "desc") => void;
}) {
  const state = sortState(sort, sortColumns);
  const keys = Object.keys(rows[0] || {});
  const download = () => {
    const url = URL.createObjectURL(
      new Blob([csv(rows)], { type: "text/csv;charset=utf-8" }),
    );
    const a = document.createElement("a");
    a.href = url;
    a.download = `merchantpulse-${tab}-page-${page}.csv`;
    a.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  };
  return (
    <section className="panel">
      <div className="panel-heading">
        <div>
          <h2>{title}</h2>
          <p>
            {total.toLocaleString("vi-VN")} dòng · 25 dòng / trang · Nhấn tiêu
            đề cột số để sắp xếp
          </p>
        </div>
        <button onClick={download} disabled={!rows.length}>
          CSV trang này
        </button>
      </div>
      {rows.length ? (
        <div className="table-scroll">
          <table>
            <thead>
              <tr>
                {keys.map((k) => {
                  const label =
                    tab === "pos" && k === "txn_count"
                      ? "GD đối soát"
                      : labels[k] || k;
                  return sortColumns.includes(k) ? (
                    <SortHeader
                      key={k}
                      column={k}
                      label={label}
                      state={state}
                      onSort={onSort}
                    />
                  ) : (
                    <th key={k}>{label}</th>
                  );
                })}
                {["sales", "region"].includes(tab) && <th>Chi tiết</th>}
              </tr>
            </thead>
            <tbody>
              {rows.map((row, i) => (
                <tr
                  key={i}
                  data-selected={selected && row.merchant_id === selected}
                >
                  <>
                    {keys.map((k) => (
                      <td
                        key={k}
                        className={
                          (k === "growth_pct" || k === "rank_change") &&
                          row[k] !== null &&
                          row[k] !== undefined
                            ? Number(row[k]) < 0
                              ? "negative"
                              : "positive"
                            : ""
                        }
                      >
                        {k === "merchant_id" ? (
                          <Link
                            href={`/merchants/${encodeURIComponent(String(row[k]))}`}
                          >
                            {String(row[k])}
                          </Link>
                        ) : (
                          format(k, row[k])
                        )}
                      </td>
                    ))}
                    {["sales", "region"].includes(tab) && (
                      <td>
                        {tab === "sales" ? (
                          <button
                            className="text-button"
                            onClick={() => onPos(String(row.merchant_id))}
                          >
                            Đối soát POS →
                          </button>
                        ) : row.geo_level === "PROVINCE" ? (
                          <button
                            className="text-button"
                            onClick={() => onRegion(row)}
                          >
                            Xem quận / huyện →
                          </button>
                        ) : null}
                      </td>
                    )}
                  </>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : (
        <p className="empty">Không có dữ liệu phù hợp. Hãy đổi bộ lọc.</p>
      )}
      <div className="pagination">
        <span>
          Trang {page} / {Math.max(1, Math.ceil(total / 25))}
        </span>
        <div>
          <button disabled={page <= 1} onClick={() => onPage(page - 1)}>
            ← Trước
          </button>
          <button
            disabled={page * 25 >= total || page >= 2000}
            onClick={() => onPage(page + 1)}
          >
            Sau →
          </button>
        </div>
      </div>
    </section>
  );
}
