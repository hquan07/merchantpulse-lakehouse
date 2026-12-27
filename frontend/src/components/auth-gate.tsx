"use client";
import { createContext, useContext, useEffect, useState } from "react";
import { AuthForm } from "./auth-form";
import { LogOut } from "lucide-react";
import { AUTH_REQUIRED } from "@/lib/api";

type User = { name: string; role: "viewer" | "operator"; demo?: boolean };
const UserContext = createContext<User | null>(null);
export const useUser = () => useContext(UserContext);
export const useCanOperate = () => useUser()?.role === "operator";

export function AccessMode() {
  const user = useUser();
  if (!user) return null;
  const label = user.demo
    ? "Demo local"
    : user.role === "operator"
      ? "Vận hành"
      : "Chỉ xem";
  return (
    <span
      className="readonly"
      role="status"
      aria-label="Chế độ truy cập"
      title={
        user.role === "operator"
          ? "Có thể xử lý cảnh báo và quản lý ngưỡng KPI"
          : "Xem báo cáo, hồ sơ và ngưỡng KPI đã lưu"
      }
    >
      <span aria-hidden="true" /> {label}
    </span>
  );
}

async function auth(
  path: string,
  body?: object,
): Promise<{ user: User | null; registration?: boolean }> {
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
  return data;
}

const message = (error: unknown) =>
  error instanceof TypeError
    ? "Không kết nối được tới API."
    : (error as Error).message;

export function AuthGate({ children }: { children: React.ReactNode }) {
  // undefined: chưa biết; null: chưa đăng nhập
  const [user, setUser] = useState<User | null | undefined>();
  const [error, setError] = useState("");
  const [registration, setRegistration] = useState(false);
  useEffect(() => {
    let active = true;
    auth("session")
      .then((data) => {
        if (active) {
          setRegistration(Boolean(data.registration));
          setUser(data.user);
        }
      })
      .catch((reason) => {
        if (!active) return;
        setUser(null);
        setError(message(reason));
      });
    const expired = () => {
      setError("Phiên đã hết hạn. Vui lòng đăng nhập lại.");
      setUser(null);
    };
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
    <AuthForm
      registration={registration}
      sessionError={error}
      submit={async (path, fields) => {
        const result = await auth(path, fields);
        if (path === "login") {
          if (!result.user) throw new Error("Không mở được phiên đăng nhập.");
          setError("");
          setUser(result.user);
        }
      }}
    />
  );
}

export function UserMenu() {
  const user = useUser();
  const [error, setError] = useState("");
  if (!user || user.demo) return null;
  return (
    <span className="user-menu">
      <span>
        {user.name} · {user.role === "operator" ? "Vận hành" : "Chỉ xem"}
      </span>
      {error && <small role="alert">{error}</small>}
      <button
        className="icon-button"
        aria-label="Đăng xuất"
        title="Đăng xuất"
        onClick={async () => {
          try {
            await auth("logout", {});
          } catch (reason) {
            setError(message(reason));
            return;
          }
          // Tải lại trang để xóa cả dữ liệu đã giữ trong bộ nhớ của người vừa đăng xuất
          window.location.reload();
        }}
      >
        <LogOut size={18} />
      </button>
    </span>
  );
}
