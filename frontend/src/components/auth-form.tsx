import { Activity, ArrowRight, Eye, EyeOff } from "lucide-react";
import { useState } from "react";

function PasswordField({ registering }: { registering: boolean }) {
  const [visible, setVisible] = useState(false);
  return (
    <div className="auth-field">
      <label htmlFor="auth-password">Mật khẩu</label>
      <div className="auth-password">
        <input
          id="auth-password"
          name="password"
          required
          maxLength={200}
          minLength={registering ? 12 : undefined}
          type={visible ? "text" : "password"}
          autoComplete={registering ? "new-password" : "current-password"}
        />
        <button
          type="button"
          aria-label={visible ? "Ẩn mật khẩu" : "Hiện mật khẩu"}
          onClick={() => setVisible(!visible)}
        >
          {visible ? <EyeOff size={19} /> : <Eye size={19} />}
        </button>
      </div>
    </div>
  );
}

export function AuthForm({
  registration,
  sessionError,
  submit,
}: {
  registration: boolean;
  sessionError: string;
  submit: (path: string, fields: Record<string, string>) => Promise<void>;
}) {
  const [registering, setRegistering] = useState(false);
  const [name, setName] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState(sessionError);
  const [success, setSuccess] = useState(false);
  const title = registering ? "Đăng ký" : "Đăng nhập";
  function switchMode() {
    setRegistering(!registering);
    setError("");
    setSuccess(false);
  }
  return (
    <main className="auth-screen">
      <section className="auth-intro" aria-label="MerchantPulse">
        <div className="auth-brand">
          <Activity size={30} className="accent" />
          <span>
            Merchant<span className="accent">Pulse</span>
          </span>
        </div>
        <div className="auth-copy">
          <h2>
            Theo dõi hiệu quả
            <br />
            thanh toán
          </h2>
          <p>
            Phân tích doanh số theo khu vực, theo dõi merchant và đối soát giao
            dịch POS.
          </p>
        </div>
        <svg
          aria-hidden="true"
          viewBox="0 0 500 180"
          preserveAspectRatio="none"
        >
          <defs>
            <linearGradient id="auth-fill" x2="0" y2="1">
              <stop stopColor="#22d3ee" stopOpacity=".3" />
              <stop offset="1" stopColor="#22d3ee" stopOpacity="0" />
            </linearGradient>
          </defs>
          <path
            d="M0 140 L40 122 68 132 98 90 130 106 172 74 205 94 250 64 292 78 330 36 375 55 406 26 445 42 500 8 V180 H0Z"
            fill="url(#auth-fill)"
          />
          <path
            d="M0 140 L40 122 68 132 98 90 130 106 172 74 205 94 250 64 292 78 330 36 375 55 406 26 445 42 500 8"
            stroke="#22d3ee"
            strokeWidth="2"
            fill="none"
          />
        </svg>
      </section>
      <form
        key={title}
        aria-busy={busy}
        onSubmit={async (event) => {
          event.preventDefault();
          if (busy) return;
          const data = new FormData(event.currentTarget);
          const password = String(data.get("password"));
          setSuccess(false);
          if (registering && password !== data.get("confirm")) {
            setError("Mật khẩu xác nhận không khớp.");
            return;
          }
          setBusy(true);
          setError("");
          try {
            await submit(registering ? "register" : "login", {
              name,
              password,
              ...(registering
                ? { invitation: String(data.get("invitation")).trim() }
                : {}),
            });
            if (registering) {
              switchMode();
              setSuccess(true);
            }
          } catch (reason) {
            setError(
              reason instanceof TypeError
                ? "Không kết nối được tới API."
                : (reason as Error).message,
            );
          } finally {
            setBusy(false);
          }
        }}
      >
        <h1>{title}</h1>
        {registering && (
          <p>Mật khẩu từ 12 đến 200 ký tự. Tài khoản mới có quyền xem.</p>
        )}
        {success && (
          <p role="status">Đăng ký thành công. Hãy đăng nhập để tiếp tục.</p>
        )}
        <label className="auth-field">
          Tên đăng nhập
          <input
            name="name"
            required
            maxLength={40}
            autoComplete="username"
            value={name}
            onChange={(event) => setName(event.target.value)}
            pattern={
              registering ? "[A-Za-z0-9][A-Za-z0-9._\\-]{1,39}" : undefined
            }
            title="2–40 ký tự, bắt đầu bằng chữ hoặc số. Có thể dùng dấu chấm, gạch dưới và gạch ngang."
          />
        </label>
        <PasswordField registering={registering} />
        {registering && (
          <>
            <label className="auth-field">
              Xác nhận mật khẩu
              <input
                name="confirm"
                type="password"
                autoComplete="new-password"
                required
                maxLength={200}
              />
            </label>
            <label className="auth-field">
              Mã mời
              <input
                name="invitation"
                autoComplete="off"
                required
                maxLength={80}
              />
            </label>
          </>
        )}
        {error && <p role="alert">{error}</p>}
        <button className="auth-submit" disabled={busy}>
          {busy ? "Đang xử lý…" : title}
          <ArrowRight size={18} />
        </button>
        {registration && (
          <div className="auth-switch">
            {registering ? "Đã có tài khoản?" : "Chưa có tài khoản?"}
            <button type="button" disabled={busy} onClick={switchMode}>
              {registering ? "Đăng nhập" : "Đăng ký"}
            </button>
          </div>
        )}
      </form>
    </main>
  );
}
