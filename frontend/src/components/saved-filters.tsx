"use client";
import { Bookmark, X } from "lucide-react";
import { useId, useRef, useState } from "react";
import {
  completeFields,
  deserialize,
  selectedFields,
  serialize,
  storageKey,
  validateScope,
  type FilterScope,
  type SavedFilter,
} from "@/lib/saved-filters";
import type { Filters, Metadata } from "@/lib/types";

export function SavedFilters({
  scope,
  current,
  meta,
  onApply,
  onReset,
}: {
  scope: FilterScope;
  current: Filters;
  meta?: Metadata;
  onApply: (values: Filters) => void;
  onReset: () => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const titleId = useId();
  const [items, setItems] = useState<SavedFilter[]>([]);
  const [name, setName] = useState("");
  const [renaming, setRenaming] = useState<string>();
  const [message, setMessage] = useState("");
  const open = () => {
    setMessage("");
    setName("");
    setRenaming(undefined);
    try {
      setItems(deserialize(scope, localStorage.getItem(storageKey(scope))));
    } catch {
      setItems([]);
      setMessage("Không đọc được bộ lọc đã lưu trên trình duyệt.");
    }
    dialog.current?.showModal();
  };
  const persist = (next: SavedFilter[]) => {
    try {
      localStorage.setItem(storageKey(scope), serialize(next));
      setItems(next);
      setMessage("");
      return true;
    } catch {
      setMessage("Trình duyệt không cho phép lưu bộ lọc.");
      return false;
    }
  };
  const save = () => {
    const label = name.trim();
    if (!label) return setMessage("Nhập tên bộ lọc.");
    if (
      items.some(
        (item) =>
          item.id !== renaming &&
          item.name.toLocaleLowerCase("vi") === label.toLocaleLowerCase("vi"),
      )
    )
      return setMessage("Tên bộ lọc đã tồn tại.");
    if (!renaming && items.length >= 20)
      return setMessage("Tối đa 20 bộ lọc cho phạm vi này.");
    if (!renaming) {
      const issue = validateScope(scope, current, meta);
      if (issue) return setMessage(issue);
    }
    const next = renaming
      ? items.map((item) =>
          item.id === renaming ? { ...item, name: label } : item,
        )
      : [
          ...items,
          {
            id: crypto.randomUUID(),
            name: label,
            filters: selectedFields(scope, current),
          },
        ];
    if (persist(next)) {
      setName("");
      setRenaming(undefined);
    }
  };
  const apply = (item: SavedFilter) => {
    const issue = validateScope(scope, item.filters, meta);
    if (issue) return setMessage(issue);
    dialog.current?.close();
    onApply(completeFields(scope, item.filters));
  };
  return (
    <>
      <button type="button" className="saved-filter-trigger" onClick={open}>
        <Bookmark size={14} aria-hidden="true" /> Bộ lọc đã lưu
      </button>
      <dialog
        className="saved-filter-dialog"
        aria-labelledby={titleId}
        ref={dialog}
        onChange={(event) => event.stopPropagation()}
        onClick={(event) => {
          if (event.target === dialog.current) dialog.current?.close();
        }}
      >
        <div className="dialog-heading">
          <h2 id={titleId}>Bộ lọc đã lưu</h2>
          <button
            className="icon-button"
            type="button"
            aria-label="Đóng bộ lọc đã lưu"
            onClick={() => dialog.current?.close()}
          >
            <X size={20} />
          </button>
        </div>
        <p className="muted">
          Lưu phạm vi đang áp dụng trên trình duyệt này. Mở liên kết báo cáo vẫn
          dùng bộ lọc trong URL.
        </p>
        <div className="saved-filter-editor">
          <label>
            {renaming ? "Tên mới" : "Tên bộ lọc"}
            <input
              value={name}
              maxLength={48}
              onChange={(e) => setName(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === "Enter") {
                  e.preventDefault();
                  save();
                }
              }}
              placeholder="Ví dụ: POS cuối tháng"
            />
          </label>
          <button type="button" onClick={save}>
            {renaming ? "Lưu tên mới" : "Lưu bộ lọc hiện tại"}
          </button>
          {renaming && (
            <button
              type="button"
              onClick={() => {
                setRenaming(undefined);
                setName("");
              }}
            >
              Hủy đổi tên
            </button>
          )}
        </div>
        {message && (
          <p className="feedback warning" role="alert">
            {message}
          </p>
        )}
        {items.length ? (
          <ul className="saved-filter-list">
            {items.map((item) => (
              <li key={item.id}>
                <div>
                  <strong>{item.name}</strong>
                  <small>
                    {Object.values(item.filters).join(" · ") || "Mặc định"}
                  </small>
                </div>
                <div className="saved-filter-actions">
                  <button
                    type="button"
                    onClick={() => apply(item)}
                    aria-label={`Áp dụng ${item.name}`}
                  >
                    Áp dụng
                  </button>
                  <button
                    type="button"
                    onClick={() => {
                      setRenaming(item.id);
                      setName(item.name);
                    }}
                    aria-label={`Đổi tên ${item.name}`}
                  >
                    Đổi tên
                  </button>
                  <button
                    type="button"
                    onClick={() => {
                      if (
                        persist(
                          items.filter((entry) => entry.id !== item.id),
                        ) &&
                        renaming === item.id
                      ) {
                        setRenaming(undefined);
                        setName("");
                      }
                    }}
                    aria-label={`Xóa ${item.name}`}
                  >
                    Xóa
                  </button>
                </div>
              </li>
            ))}
          </ul>
        ) : (
          <p>Chưa có bộ lọc đã lưu.</p>
        )}
        <button
          type="button"
          onClick={() => {
            dialog.current?.close();
            onReset();
          }}
        >
          Đặt lại mặc định
        </button>
      </dialog>
    </>
  );
}
