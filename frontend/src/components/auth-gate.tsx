"use client";
import { createContext, useContext, useEffect, useState } from "react";
import { LogOut } from "lucide-react";
import { AUTH_REQUIRED } from "@/lib/api";

type User = { name: string; role: "viewer" | "operator"; demo?: boolean };
const UserContext = createContext<User | null>(null);
export const useUser = () => useContext(UserContext);

async function auth(path: string, body?: object): Promise<User | null> {
  const response = await fetch("/api/auth/" + path, {
    cache: "no-store",
    ...(body
      ? {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(body),
        }
      : {}),
  });
  const data = await response.json().catch(() => {
    throw new Error("API chưa sẵn sàng. Thử lại sau.");
  });
  if (!response.ok)
    throw new Error(data.error || "API chưa sẵn sàng. Thử lại sau.");
  return data.user;
}

const message = (error: unknown) =>
  error instanceof TypeError
    ? "Không kết nối được tới API."
    : (error as Error).message;

export function AuthGate({ children }: { children: React.ReactNode }) {
  // undefined: chưa biết; null: chưa đăng nhập
  const [user, setUser] = useState<User | null | undefined>();
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  useEffect(() => {
    let active = true;
    auth("session")
      .then((value) => active && setUser(value))
      .catch((reason) => {
        if (!active) return;
        setUser(null);
        setError(message(reason));
      });
    const expired = () => setUser(null);
    window.addEventListener(AUTH_REQUIRED, expired);
    return () => {
      active = false;
      window.removeEventListener(AUTH_REQUIRED, expired);
    };
  }, []);
  if (user === undefined)
    return <p className="loading">Đang mở MerchantPulse…</p>;
  if (user)
    return <UserContext.Provider value={user}>{children}</UserContext.Provider>;
  return (
    <main className="login">
      <form
        className="panel"
        onSubmit={async (event) => {
          event.preventDefault();
          const form = new FormData(event.currentTarget);
          setBusy(true);
          setError("");
          try {
            setUser(
              await auth("login", {
                name: form.get("name"),
                password: form.get("password"),
              }),
            );
          } catch (reason) {
            setError(message(reason));
          } finally {
            setBusy(false);
          }
        }}
      >
        <h1>Đăng nhập MerchantPulse</h1>
        <label>
          Tên đăng nhập
          <input name="name" autoComplete="username" required maxLength={40} />
        </label>
        <label>
          Mật khẩu
          <input
            name="password"
            type="password"
            autoComplete="current-password"
            required
            maxLength={200}
          />
        </label>
        {error && <p role="alert">{error}</p>}
        <button disabled={busy}>{busy ? "Đang kiểm tra…" : "Đăng nhập"}</button>
      </form>
    </main>
  );
}

export function UserMenu() {
  const user = useUser();
  if (!user || user.demo) return null;
  return (
    <span className="user-menu">
      <span>
        {user.name} · {user.role === "operator" ? "Vận hành" : "Chỉ xem"}
      </span>
      <button
        className="icon-button"
        aria-label="Đăng xuất"
        title="Đăng xuất"
        onClick={async () => {
          await auth("logout", {}).catch(() => {});
          // Tải lại trang để xóa cả dữ liệu đã giữ trong bộ nhớ của người vừa đăng xuất
          window.location.reload();
        }}
      >
        <LogOut size={18} />
      </button>
    </span>
  );
}
