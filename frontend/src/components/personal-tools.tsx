"use client";
import Link from "next/link";
import { useEffect, useState } from "react";
import { usePathname } from "next/navigation";

type Saved = { name: string; href: string };
export function PersonalTools() {
  const path = usePathname();
  const [health, setHealth] = useState<Record<string, string>>({});
  const checkHealth = async () => {
    try {
      const r = await fetch("/api/service-status");
      if (!r.ok) throw Error();
      setHealth(await r.json());
    } catch {
      setHealth({ API: "Không kết nối được" });
    }
  };
  const [saved, setSaved] = useState<Saved[]>([]),
    [watches, setWatches] = useState<string[]>([]),
    [error, setError] = useState("");
  useEffect(() => {
    const timer = setTimeout(() => {
      try {
        setSaved(JSON.parse(localStorage.getItem("mp-filters") || "[]"));
        setWatches(JSON.parse(localStorage.getItem("mp-watches") || "[]"));
      } catch {
        setError("Không đọc được dữ liệu cá nhân đã lưu.");
      }
    }, 0);
    const sync = () => {
      try {
        setWatches(JSON.parse(localStorage.getItem("mp-watches") || "[]"));
      } catch {
        setError("Không đọc được watchlist.");
      }
    };
    window.addEventListener("mp-personal-change", sync);
    return () => {
      clearTimeout(timer);
      window.removeEventListener("mp-personal-change", sync);
    };
  }, [path]);
  const save = () => {
    const name = prompt("Tên phạm vi báo cáo");
    if (!name?.trim()) return;
    try {
      const next = [
        ...saved.filter((x) => x.name !== name),
        { name: name.slice(0, 80), href: location.pathname + location.search },
      ];
      localStorage.setItem("mp-filters", JSON.stringify(next));
      setSaved(next);
    } catch {
      setError("Trình duyệt không cho phép lưu dữ liệu cá nhân.");
    }
  };
  return (
    <details className="personal-tools panel">
      <summary>Không gian cá nhân · Bộ lọc đã lưu & merchant theo dõi</summary>
      <p>Chỉ lưu trong trình duyệt này.</p>
      <button onClick={checkHealth}>Kiểm tra dịch vụ</button>
      {Object.entries(health).map(([name, value]) => (
        <p key={name}>
          {name}: {value}
        </p>
      ))}
      <button onClick={save}>Lưu bộ lọc hiện tại</button>
      {error && <p role="alert">{error}</p>}
      <div>
        {saved.map((x) => (
          <span key={x.name}>
            <Link href={x.href}>{x.name}</Link>
            <button
              aria-label={`Xóa ${x.name}`}
              onClick={() => {
                try {
                  const next = saved.filter((y) => y.name !== x.name);
                  localStorage.setItem("mp-filters", JSON.stringify(next));
                  setSaved(next);
                } catch {
                  setError("Không lưu được thay đổi.");
                }
              }}
            >
              ×
            </button>
          </span>
        ))}
      </div>
      <div>
        {watches.map((id) => (
          <Link key={id} href={`/merchants/${encodeURIComponent(id)}`}>
            {id} ·{" "}
          </Link>
        ))}
      </div>
    </details>
  );
}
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
            window.dispatchEvent(new Event("mp-personal-change"));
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
