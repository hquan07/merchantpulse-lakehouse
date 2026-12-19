import { expect, it } from "vitest";
import { compareNumeric, sortState, nextDirection } from "../src/lib/sorting";
it("compares signed decimal strings exactly and leaves missing values last in both directions", () => {
  expect(
    compareNumeric("9007199254740993.25", "9007199254740993.24", "asc"),
  ).toBe(1);
  expect(compareNumeric("-100.2", "-99", "asc")).toBe(-1);
  expect(compareNumeric(1e-7, "0.0000002", "asc")).toBe(-1);
  expect(compareNumeric(null, 0, "asc")).toBe(1);
  expect(compareNumeric(null, 0, "desc")).toBe(1);
  expect(compareNumeric("0.100", "0.1", "asc")).toBe(0);
});
it("maps existing sort links and toggles direction for the selected header", () => {
  expect(sortState("rank", ["rank"])).toEqual({
    column: "rank",
    direction: "asc",
  });
  expect(nextDirection(sortState("rank", ["rank"]), "rank")).toBe("desc");
  expect(sortState("prev_rank_desc", ["prev_rank"])).toEqual({
    column: "prev_rank",
    direction: "desc",
  });
  expect(nextDirection(undefined, "revenue")).toBe("asc");
});
