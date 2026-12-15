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
