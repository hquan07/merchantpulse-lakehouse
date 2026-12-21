import type { Value } from "./types";
export type SortState = { column: string; direction: "asc" | "desc" };
export function sortState(
  token: string,
  columns: string[],
): SortState | undefined {
  for (const column of columns)
    for (const direction of ["asc", "desc"] as const)
      if (token === `${column}_${direction}`) return { column, direction };
  const legacy: Record<string, SortState> = {
    revenue: { column: "revenue", direction: "desc" },
    growth: { column: "growth_pct", direction: "desc" },
    rank: { column: "rank", direction: "asc" },
  };
  return legacy[token];
}
export function nextDirection(
  state: SortState | undefined,
  column: string,
): "asc" | "desc" {
  return state?.column === column && state.direction === "asc" ? "desc" : "asc";
}
// Preserve decimal-string precision, including numeric values written in scientific notation.
function decimalParts(value: Value): { integer: bigint; scale: number } {
  const match = /^(-?)(\d+)(?:\.(\d*))?(?:e([+-]?\d+))?$/i.exec(String(value));
  if (!match) throw new Error("Expected a numeric value");
  return {
    integer: BigInt((match[1] || "") + match[2] + (match[3] || "")),
    scale: (match[3]?.length || 0) - Number(match[4] || 0),
  };
}
export function compareNumeric(
  a: Value | undefined,
  b: Value | undefined,
  direction: "asc" | "desc",
): number {
  if (a === null || a === undefined)
    return b === null || b === undefined ? 0 : 1;
  if (b === null || b === undefined) return -1;
  const x = decimalParts(a),
    y = decimalParts(b),
    scale = Math.max(x.scale, y.scale);
  const left = x.integer * 10n ** BigInt(scale - x.scale),
    right = y.integer * 10n ** BigInt(scale - y.scale);
  return (
    (left < right ? -1 : left > right ? 1 : 0) * (direction === "asc" ? 1 : -1)
  );
}
