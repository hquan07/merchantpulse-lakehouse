"use client";
import { useEffect, useState } from "react";

export function usePanelState(key: string) {
  const [collapsed, setCollapsed] = useState(false);
  useEffect(() => {
    const timer = setTimeout(() => {
      const smallScreen =
        typeof window.matchMedia === "function"
          ? window.matchMedia("(max-width: 700px)").matches
          : window.innerWidth <= 700;
      try {
        const saved = sessionStorage.getItem(key);
        setCollapsed(saved === null ? smallScreen : saved === "closed");
      } catch {
        setCollapsed(smallScreen);
      }
    }, 0);
    return () => clearTimeout(timer);
  }, [key]);
  return [
    collapsed,
    () =>
      setCollapsed((value) => {
        try {
          sessionStorage.setItem(key, value ? "open" : "closed");
        } catch {
          /* View preference remains usable in memory. */
        }
        return !value;
      }),
  ] as const;
}
