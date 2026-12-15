"use client";
import { useEffect, useId, useRef, useState } from "react";
import { Check, Copy, MoreHorizontal } from "lucide-react";

export function ReportActions({ path }: { path: string | null }) {
  const [open, setOpen] = useState(false);
  const [notice, setNotice] = useState<{ text: string; error: boolean }>();
  const root = useRef<HTMLDivElement>(null);
  const trigger = useRef<HTMLButtonElement>(null);
  const item = useRef<HTMLButtonElement>(null);
  const timer = useRef<ReturnType<typeof setTimeout>>(undefined);
  const mounted = useRef(false);
  const copyId = useRef(0);
  const menuId = useId();

  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
      if (timer.current !== undefined) clearTimeout(timer.current);
    };
  }, []);
  useEffect(() => {
    if (!open) return;
    item.current?.focus();
    const dismiss = (event: PointerEvent) => {
      if (!root.current?.contains(event.target as Node)) setOpen(false);
    };
    document.addEventListener("pointerdown", dismiss);
    return () => document.removeEventListener("pointerdown", dismiss);
  }, [open]);

  const close = () => {
    setOpen(false);
    trigger.current?.focus();
  };
  const copy = async () => {
    if (!path) return;
    const id = ++copyId.current;
    close();
    let error = false;
    try {
      await navigator.clipboard.writeText(new URL(path, location.origin).href);
    } catch {
      error = true;
    }
    if (!mounted.current || id !== copyId.current) return;
    if (timer.current !== undefined) clearTimeout(timer.current);
    setNotice({
      text: error
        ? "Không thể sao chép. Hãy sao chép URL từ thanh địa chỉ."
        : "Đã sao chép",
      error,
    });
    timer.current = setTimeout(() => setNotice(undefined), error ? 5000 : 3000);
  };

  return (
    <>
      <div
        className="report-actions"
        ref={root}
        onBlur={(event) => {
          if (!event.currentTarget.contains(event.relatedTarget as Node | null))
            setOpen(false);
        }}
        onKeyDown={(event) => {
          if (event.key === "Escape" && open) {
            event.preventDefault();
            close();
          } else if (
            ["ArrowDown", "ArrowUp", "Home", "End"].includes(event.key)
          ) {
            event.preventDefault();
            if (!open) setOpen(true);
            else item.current?.focus();
          }
        }}
      >
        <button
          type="button"
          ref={trigger}
          aria-haspopup="menu"
          aria-expanded={open}
          aria-controls={menuId}
          onClick={() => setOpen(!open)}
        >
          Thao tác <MoreHorizontal size={17} aria-hidden="true" />
        </button>
        {open && (
          <div
            className="report-menu"
            id={menuId}
            role="menu"
            aria-label="Thao tác báo cáo"
          >
            <button
              type="button"
              role="menuitem"
              ref={item}
              disabled={!path}
              onClick={copy}
            >
              <Copy size={15} aria-hidden="true" /> Sao chép liên kết bộ lọc
            </button>
          </div>
        )}
      </div>
      {notice && (
        <div
          className={`copy-toast ${notice.error ? "copy-toast-error" : ""}`}
          role="status"
          aria-live="polite"
          aria-atomic="true"
        >
          {!notice.error && <Check size={17} aria-hidden="true" />}
          {notice.text}
        </div>
      )}
    </>
  );
}
