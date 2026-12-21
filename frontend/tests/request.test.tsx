import { StrictMode } from "react";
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
  await waitFor(() => expect(signals[0].aborted).toBe(true));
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

it("shares an in-flight request and does not abort when one subscriber leaves", async () => {
  let resolve!: (response: Response) => void;
  let signal!: AbortSignal;
  const fetch = vi.fn((_url: string, options: RequestInit) => {
    signal = options.signal as AbortSignal;
    return new Promise<Response>((done) => (resolve = done));
  });
  vi.stubGlobal("fetch", fetch);
  const first = renderHook(() => useQuery<{ value: string }>("/shared"));
  const second = renderHook(() => useQuery<{ value: string }>("/shared"));
  expect(fetch).toHaveBeenCalledTimes(1);
  first.unmount();
  await act(async () => {
    await new Promise((done) => setTimeout(done, 5));
  });
  expect(signal.aborted).toBe(false);
  await act(async () =>
    resolve(new Response(JSON.stringify({ value: "shared" }))),
  );
  await waitFor(() => expect(second.result.current.data?.value).toBe("shared"));
});

it("does not reuse a completed request or error on refresh", async () => {
  const fetch = vi
    .fn()
    .mockResolvedValueOnce(
      new Response(JSON.stringify({ error: "retry me" }), { status: 503 }),
    )
    .mockResolvedValueOnce(new Response(JSON.stringify({ value: "new" })));
  vi.stubGlobal("fetch", fetch);
  const { result, rerender } = renderHook(
    ({ refresh }) => useQuery<{ value: string }>("/retry", refresh),
    { initialProps: { refresh: 0 } },
  );
  await waitFor(() => expect(result.current.error).toBe("retry me"));
  rerender({ refresh: 1 });
  await waitFor(() => expect(result.current.data?.value).toBe("new"));
  expect(fetch).toHaveBeenCalledTimes(2);
});

it("deduplicates React StrictMode setup/cleanup without losing the response", async () => {
  const fetch = vi
    .fn()
    .mockResolvedValue(new Response(JSON.stringify({ value: "strict" })));
  vi.stubGlobal("fetch", fetch);
  const { result } = renderHook(() => useQuery<{ value: string }>("/strict"), {
    wrapper: ({ children }) => <StrictMode>{children}</StrictMode>,
  });
  await waitFor(() => expect(result.current.data?.value).toBe("strict"));
  expect(fetch).toHaveBeenCalledTimes(1);
});

it("reuses metadata across tabs, retains it during explicit refresh and expires after a minute", async () => {
  const now = Date.now();
  const clock = vi.spyOn(Date, "now").mockReturnValue(now);
  const initial = {
    periods: [],
    mcc: [],
    provinces: [],
    areas: [],
    statuses: [],
    freshness: [],
  };
  let resolve!: (response: Response) => void;
  const fetch = vi
    .fn()
    .mockResolvedValueOnce(new Response(JSON.stringify(initial)))
    .mockImplementationOnce(
      () =>
        new Promise<Response>((done) => {
          resolve = done;
        }),
    )
    .mockResolvedValueOnce(new Response(JSON.stringify(initial)));
  vi.stubGlobal("fetch", fetch);
  try {
    const first = renderHook(
      ({ refresh }) => useQuery<typeof initial>("/api/metadata", refresh),
      { initialProps: { refresh: 0 } },
    );
    await waitFor(() => expect(first.result.current.data).toEqual(initial));
    const second = renderHook(() => useQuery<typeof initial>("/api/metadata"));
    expect(second.result.current.data).toEqual(initial);
    await waitFor(() => expect(fetch).toHaveBeenCalledTimes(1));
    // An explicit refresh after expiry still supplies the old options so that
    // the report request can start while metadata revalidates.
    clock.mockReturnValue(now + 61_000);
    first.rerender({ refresh: 1 });
    expect(first.result.current.data).toEqual(initial);
    await waitFor(() => expect(fetch).toHaveBeenCalledTimes(2));
    const updated = {
      ...initial,
      mcc: [{ mcc_code: "5812", mcc_name: "Ăn uống" }],
    };
    await act(async () => resolve(new Response(JSON.stringify(updated))));
    await waitFor(() => expect(first.result.current.data).toEqual(updated));
    clock.mockReturnValue(now + 122_000);
    renderHook(() => useQuery<typeof initial>("/api/metadata"));
    await waitFor(() => expect(fetch).toHaveBeenCalledTimes(3));
  } finally {
    clock.mockRestore();
  }
});

it("Insights report ignores late responses from a previous scope or run", async () => {
  const { useInsightReport } =
    await import("../src/components/use-insight-report");
  const pending = new Map<string, (response: Response) => void>();
  const captured = new Map<string, AbortSignal>();
  vi.stubGlobal(
    "fetch",
    vi.fn((path: string, options: RequestInit) => {
      if (path === "/api/insights/metadata")
        return Promise.resolve(
          new Response(JSON.stringify({ status: "historical", run_id: "run" })),
        );
      captured.set(path, options.signal as AbortSignal);
      return new Promise<Response>((resolve) => pending.set(path, resolve));
    }),
  );
  const base = {
    kind: "alerts" as const,
    severity: "",
    mcc: "",
    start: "2026-11-01",
    end: "2026-11-30",
    page: 1,
    refresh: 0,
    sort: "date",
  };
  const { result, rerender } = renderHook(
    ({ merchant }) => useInsightReport({ ...base, merchant }),
    { initialProps: { merchant: "M1" } },
  );
  await waitFor(() => expect(pending.size).toBe(1));
  const first = [...pending.keys()][0];
  rerender({ merchant: "M2" });
  expect(result.current.data).toBeUndefined();
  await waitFor(() => expect(pending.size).toBe(2));
  expect(captured.get(first)?.aborted).toBe(true);
  const second = [...pending.keys()][1];
  await act(async () =>
    pending.get(second)!(
      new Response(
        JSON.stringify({
          status: "historical",
          run_id: "run",
          rows: [{ merchant_id: "M2" }],
        }),
      ),
    ),
  );
  await waitFor(() =>
    expect(result.current.data?.rows?.[0].merchant_id).toBe("M2"),
  );
  await act(async () =>
    pending.get(first)!(
      new Response(
        JSON.stringify({
          status: "historical",
          run_id: "run",
          rows: [{ merchant_id: "M1" }],
        }),
      ),
    ),
  );
  expect(result.current.data?.rows?.[0].merchant_id).toBe("M2");
});
