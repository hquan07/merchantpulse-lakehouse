import { afterEach, expect, it, vi } from "vitest";
import { act, renderHook, waitFor, cleanup } from "@testing-library/react";
import { useQuery } from "../src/lib/api";
afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});
it("does not show previous scope or let a late response overwrite the current one", async () => {
  const pending = new Map<string, (response: Response) => void>();
  const signals: AbortSignal[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn((url: string, options: RequestInit) => {
      signals.push(options.signal as AbortSignal);
      return new Promise<Response>((resolve) => pending.set(url, resolve));
    }),
  );
  const { result, rerender } = renderHook(
    ({ path }) => useQuery<{ value: string }>(path),
    { initialProps: { path: "/api/first" } },
  );
  rerender({ path: "/api/second" });
  expect(signals[0].aborted).toBe(true);
  expect(result.current.data).toBeUndefined();
  await act(async () =>
    pending.get("/api/second")!(
      new Response(JSON.stringify({ value: "second" })),
    ),
  );
  await waitFor(() => expect(result.current.data?.value).toBe("second"));
  await act(async () =>
    pending.get("/api/first")!(
      new Response(JSON.stringify({ value: "first" })),
    ),
  );
  expect(result.current.data?.value).toBe("second");
});
