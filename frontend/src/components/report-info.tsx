"use client";
import { useEffect, useRef, type ReactNode } from "react";
import { CircleHelp, ChevronDown } from "lucide-react";

export function ReportInfo({ children }: { children: ReactNode }) {
  const root = useRef<HTMLDetailsElement>(null);
  useEffect(() => {
    const outside = (event: PointerEvent) => {
      if (root.current && !root.current.contains(event.target as Node))
        root.current.open = false;
    };
    const escape = (event: KeyboardEvent) => {
      if (event.key === "Escape" && root.current?.open) {
        root.current.open = false;
        root.current.querySelector("summary")?.focus();
      }
    };
    document.addEventListener("pointerdown", outside);
    document.addEventListener("keydown", escape);
    return () => {
      document.removeEventListener("pointerdown", outside);
      document.removeEventListener("keydown", escape);
    };
  }, []);
  return (
    <details ref={root} className="report-info">
      <summary>
        <CircleHelp size={15} aria-hidden="true" />
        Thông tin báo cáo
        <ChevronDown size={14} aria-hidden="true" />
      </summary>
      <div className="report-info-content">{children}</div>
    </details>
  );
}
