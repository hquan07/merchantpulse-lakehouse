export type ChartRange = { start: number; end: number };

export function zoomRange(
  range: ChartRange,
  rowCount: number,
  factor: number,
): ChartRange {
  if (rowCount <= 1) return { start: 0, end: 0 };
  const count = range.end - range.start + 1;
  const length = Math.max(2, Math.min(rowCount, Math.round(count * factor)));
  const start = Math.max(
    0,
    Math.min(
      rowCount - length,
      Math.round((range.start + range.end - length + 1) / 2),
    ),
  );
  return { start, end: Math.min(rowCount - 1, start + length - 1) };
}
