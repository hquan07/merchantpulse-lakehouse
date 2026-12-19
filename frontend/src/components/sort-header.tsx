"use client";
import { ArrowDown, ArrowUp, ArrowUpDown } from "lucide-react";
import { nextDirection, type SortState } from "@/lib/sorting";
export function SortHeader({
  column,
  label,
  state,
  onSort,
}: {
  column: string;
  label: string;
  state?: SortState;
  onSort: (column: string, direction: "asc" | "desc") => void;
}) {
  const active = state?.column === column;
  const direction = nextDirection(state, column);
  const Icon = active
    ? state.direction === "asc"
      ? ArrowUp
      : ArrowDown
    : ArrowUpDown;
  return (
    <th
      className="numeric"
      aria-sort={
        active
          ? state.direction === "asc"
            ? "ascending"
            : "descending"
          : "none"
      }
    >
      <button
        type="button"
        className={`sort-header ${active ? "active" : ""}`}
        aria-label={`${label}: sắp xếp ${direction === "asc" ? "tăng" : "giảm"} dần`}
        title={`Sắp xếp ${direction === "asc" ? "tăng" : "giảm"} dần`}
        onClick={() => onSort(column, direction)}
      >
        {label}
        <Icon size={13} aria-hidden="true" />
      </button>
    </th>
  );
}
