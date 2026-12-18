"use client";
import { useEffect, useState } from "react";

export function WatchButton({ merchantId }: { merchantId: string }) {
  const [active, setActive] = useState(false),
    [error, setError] = useState("");
  useEffect(() => {
    const timer = setTimeout(() => {
      try {
        setActive(
          JSON.parse(localStorage.getItem("mp-watches") || "[]").includes(
            merchantId,
          ),
        );
      } catch {
        setError("Không đọc được watchlist.");
      }
    }, 0);
    return () => clearTimeout(timer);
  }, [merchantId]);
  return (
    <>
      <button
        aria-pressed={active}
        onClick={() => {
          try {
            const ids: string[] = JSON.parse(
              localStorage.getItem("mp-watches") || "[]",
            );
            localStorage.setItem(
              "mp-watches",
              JSON.stringify(
                active
                  ? ids.filter((x) => x !== merchantId)
                  : [...new Set([...ids, merchantId])],
              ),
            );
            setActive(!active);
          } catch {
            setError("Không lưu được watchlist.");
          }
        }}
      >
        {active ? "Đang theo dõi ★" : "Theo dõi merchant ☆"}
      </button>
      {error && <p role="alert">{error}</p>}
    </>
  );
}
