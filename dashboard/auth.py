"""Đăng nhập dashboard, tắt mặc định: bản demo mở thẳng, nhưng chỉ cho trình duyệt trên chính máy này.

MP_DASHBOARD_LOGIN=1 bật đăng nhập: phiên cookie ký, mật khẩu băm scrypt, quyền xem hoặc vận hành.
Người dùng nằm trong một file JSON do lệnh sau tạo, không có tài khoản hay mật khẩu mặc định:
    python -m dashboard.auth add TEN --role operator
"""

from __future__ import annotations

import argparse
import getpass
import hmac
import json
import os
import re
import secrets
import sys
import threading
import time
from datetime import timedelta
from pathlib import Path

from flask import current_app, g, jsonify, redirect, render_template, request, session
from werkzeug.security import check_password_hash, generate_password_hash

from dashboard import accounts

ROLES = ("viewer", "operator")
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{1,39}")
MIN_PASSWORD = 12
OPEN = {"static", "service_status", "prometheus_metrics"}
PUBLIC = OPEN | {"login_page", "login_api", "register_api", "session_info"}
# Khóa WSGI cho client chạy trong cùng tiến trình (test, nghiệm thu). Header HTTP luôn có tiền tố HTTP_ nên
# không thể đặt được khóa này từ bên ngoài.
LOCAL_USER = "merchantpulse.local_user"
DEMO = {"name": "demo", "role": "operator", "demo": True}
LOOPBACK = {"127.0.0.1", "localhost", "::1"}
MAX_FAILURES, MAX_REGISTRATIONS, LOCK_SECONDS = 5, 10, 60
_failures: dict[str, list[float]] = {}
_lock = threading.Lock()
_dummy = generate_password_hash(secrets.token_hex(16))


def users_path() -> Path:
    return Path(os.getenv("MP_DASHBOARD_USERS", ".dashboard/users.json"))


def users() -> dict[str, dict]:
    if accounts.enabled():
        with accounts.connection() as db:
            return accounts.read_users(db)
    path = users_path()
    return json.loads(path.read_text()) if path.exists() else {}


def write_private(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = path.with_suffix(".tmp")
    with os.fdopen(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as out:
        out.write(text)
    temporary.replace(path)


def secret_key() -> str:
    """Khóa ký phiên: từ môi trường, hoặc file cạnh danh sách người dùng để phiên sống qua restart.

    File do save_user tạo. Chưa có người dùng thì không ai đăng nhập được, nên một khóa tạm trong bộ nhớ là đủ.
    """
    if key := os.getenv("MP_DASHBOARD_SECRET_KEY"):
        if len(key) < 32:
            raise ValueError("MP_DASHBOARD_SECRET_KEY cần ít nhất 32 ký tự")
        return key
    path = users_path().with_name("session.key")
    return path.read_text() if path.exists() else secrets.token_hex(32)


def save_user(name: str, password: str, role: str) -> None:
    if not NAME.fullmatch(name) or role not in ROLES:
        raise ValueError("Tên gồm 2–40 chữ, số, dấu . _ - và quyền là viewer hoặc operator")
    if len(password) < MIN_PASSWORD:
        raise ValueError(f"Mật khẩu cần ít nhất {MIN_PASSWORD} ký tự")
    key = users_path().with_name("session.key")
    if not key.exists():
        write_private(key, secrets.token_hex(32))
    record = {"password": generate_password_hash(password), "role": role}
    if accounts.enabled():
        accounts.save(name, record["password"], role)
        return
    write_private(users_path(), json.dumps({**users(), name: record}, indent=2) + "\n")


def _stamp(record: dict) -> str:
    """Đổi mật khẩu, vai trò hoặc xóa người dùng làm phiên cũ hết hiệu lực."""
    return record["password"][-16:] + record["role"]


def set_role(name: str, role: str) -> None:
    """Đổi quyền, giữ nguyên mật khẩu và yêu cầu các phiên cũ đăng nhập lại."""
    if role not in ROLES:
        raise ValueError("Quyền phải là viewer hoặc operator")
    if accounts.enabled():
        with accounts.connection() as db:
            if not db.execute(
                "UPDATE users SET role=?, updated_at=? WHERE username=? AND is_active=1",
                (role, int(time.time()), name),
            ).rowcount:
                raise ValueError("Không có người dùng này")
    else:
        records = users()
        if name not in records:
            raise ValueError("Không có người dùng này")
        records[name]["role"] = role
        write_private(users_path(), json.dumps(records, indent=2) + "\n")


def required() -> bool:
    return os.getenv("MP_DASHBOARD_LOGIN") == "1"


def from_this_machine() -> bool:
    """Next.js chuyển tiếp từ 127.0.0.1 nên phải xem cả tên máy mà trình duyệt đã gõ."""
    hosts = [request.host, *request.headers.get("X-Forwarded-Host", "").split(",")]
    names = {host.strip().rsplit(":", 1)[0].strip("[]") for host in hosts if host.strip()}
    return request.remote_addr in LOOPBACK and names <= LOOPBACK


def lookup(name):
    return accounts.lookup(name) if accounts.enabled() else users().get(name)


def current_user() -> dict | None:
    if local := request.environ.get(LOCAL_USER):
        return local
    name = session.get("user") if required() else None
    record = lookup(name) if name else None
    if record and hmac.compare_digest(session.get("stamp", ""), _stamp(record)):
        return {"name": name, "role": record["role"]}
    token, given = os.getenv("MP_DASHBOARD_SERVICE_TOKEN", ""), request.headers.get("Authorization", "")
    if len(token) >= 32 and hmac.compare_digest(given.encode(), f"Bearer {token}".encode()):
        return {"name": "service", "role": "viewer"}
    return DEMO if not required() and from_this_machine() else None


def actor() -> str | None:
    """Người đang thao tác, lấy từ phiên chứ không từ nội dung gửi lên."""
    user = g.get("user")
    return user["name"] if user else None


def sign_in(name: str, password: str) -> str | None:
    """Mở phiên; trả lý do nếu từ chối. Tên không tồn tại vẫn tốn thời gian băm như thường."""
    now = time.monotonic()
    with _lock:
        recent = [t for t in _failures.get(name, []) if now - t < LOCK_SECONDS]
        if len(recent) >= MAX_FAILURES:
            return "Sai quá nhiều lần. Thử lại sau một phút."
        # Ghi trước khi băm để các yêu cầu song song không vượt được giới hạn
        if len(_failures) > 1000:
            for key, attempts in list(_failures.items()):
                if now - attempts[-1] >= LOCK_SECONDS:
                    del _failures[key]
            if len(_failures) > 1000:
                return "Quá nhiều yêu cầu. Thử lại sau một phút."
        _failures[name] = [*recent, now]
    record = lookup(name)
    if not check_password_hash(record["password"] if record else _dummy, password) or not record:
        return "Sai tên đăng nhập hoặc mật khẩu."
    with _lock:
        _failures.pop(name, None)
    if accounts.enabled():
        with accounts.connection() as db:
            db.execute("UPDATE users SET last_login_at=? WHERE username=? AND password_hash=?",
                       (int(time.time()), name, record["password"]))
    session.clear()
    session.permanent = True
    session.update(user=name, stamp=_stamp(record))
    return None


def configure(app) -> None:
    if accounts.enabled():
        with accounts.connection() as db:
            db.execute("SELECT id FROM invitations LIMIT 1")
        if not os.getenv("MP_DASHBOARD_SECRET_KEY") and not users_path().with_name("session.key").exists():
            raise RuntimeError("Thiếu khóa phiên. Chạy migrate trước khi mở dashboard.")
    app.secret_key = secret_key()
    app.config.update(
        SESSION_COOKIE_NAME="mp_session",
        SESSION_COOKIE_HTTPONLY=True,
        SESSION_COOKIE_SAMESITE="Strict",
        SESSION_COOKIE_SECURE=os.getenv("MP_DASHBOARD_HTTPS") == "1",
        PERMANENT_SESSION_LIFETIME=timedelta(hours=12),
    )


def changes_data() -> bool:
    return request.method not in ("GET", "HEAD", "OPTIONS")


def foreign_origin() -> bool:
    """Yêu cầu ghi đến từ trang khác: chặn CSRF ngay cả khi trình duyệt gửi kèm cookie."""
    origin = request.headers.get("Origin")
    host = request.headers.get("X-Forwarded-Host", request.host)
    scheme = "https" if current_app.config["SESSION_COOKIE_SECURE"] else "http"
    allowed = os.getenv("MP_DASHBOARD_ORIGIN", f"{scheme}://{host}")
    return request.headers.get("Sec-Fetch-Site") in ("cross-site", "same-site") or bool(origin and origin != allowed)


def require_login():
    """Chạy trước mọi yêu cầu; trả None là cho qua."""
    if changes_data() and foreign_origin():
        return jsonify(error="Nguồn yêu cầu không hợp lệ."), 403
    g.user = current_user()
    if g.user is None and not required() and request.endpoint not in OPEN:
        return jsonify(error="Bản demo chỉ mở trên máy đang chạy. Đặt MP_DASHBOARD_LOGIN=1 để dùng qua mạng."), 403
    if request.endpoint in PUBLIC:
        return None
    if g.user is None:
        return (jsonify(error="Cần đăng nhập."), 401) if request.path.startswith("/api/") else redirect("/login")
    if changes_data() and request.endpoint != "logout" and g.user["role"] != "operator":
        return jsonify(error="Tài khoản chỉ có quyền xem."), 403
    return None


def login_page():
    if not required():
        return redirect("/")
    error = None
    if request.method == "POST":
        error = sign_in(request.form.get("name", "")[:40], request.form.get("password", "")[:200])
        if error is None:
            return redirect("/")
    return render_template("login.html", error=error), 401 if error else 200


def login_api():
    body = request.get_json(silent=True)
    name, password = (body.get("name"), body.get("password")) if isinstance(body, dict) else (None, None)
    if not isinstance(name, str) or not isinstance(password, str) or len(name) > 40 or len(password) > 200:
        return jsonify(error="Cần tên đăng nhập và mật khẩu."), 400
    if error := sign_in(name, password):
        return jsonify(error=error), 401
    return jsonify(user=current_user())


def registration_error(body) -> str | None:
    if not isinstance(body, dict) or set(body) != {"name", "password", "invitation"}:
        return "Thông tin đăng ký không hợp lệ."
    name, password, token = body["name"], body["password"], body["invitation"]
    if not isinstance(name, str) or not NAME.fullmatch(name):
        return "Tên đăng nhập không hợp lệ."
    if not isinstance(password, str) or not MIN_PASSWORD <= len(password) <= 200:
        return "Mật khẩu cần từ 12 đến 200 ký tự."
    if not isinstance(token, str) or not re.fullmatch(r"[A-Za-z0-9_-]{43}", token):
        return "Mã mời không hợp lệ."
    return None


def registrations_exhausted() -> bool:
    """Đếm chung mọi người gọi: mã mời dài nên giới hạn này chỉ chặn dò hàng loạt."""
    with _lock:
        now = time.monotonic()
        recent = [t for t in _failures.get(":register", []) if now - t < LOCK_SECONDS]
        if len(recent) >= MAX_REGISTRATIONS:
            return True
        _failures[":register"] = [*recent, now]
        return False


def register_api():
    if not required() or not accounts.enabled() or g.user:
        return jsonify(error="Đăng ký hiện không khả dụng."), 403
    if request.content_length and request.content_length > 4096:
        return jsonify(error="Dữ liệu quá lớn."), 413
    body = request.get_json(silent=True)
    if error := registration_error(body):
        return jsonify(error=error), 400
    if registrations_exhausted():
        return jsonify(error="Quá nhiều yêu cầu. Thử lại sau một phút."), 429
    error, status = accounts.redeem(body["name"], body["password"], body["invitation"])
    return (jsonify(error=error) if error else jsonify(name=body["name"])), status


def session_info():
    response = jsonify(user=g.user, registration=required() and accounts.enabled())
    response.headers["Cache-Control"] = "no-store"
    return response


def logout():
    session.clear()
    return jsonify(user=None)


def register(app) -> None:
    configure(app)
    app.before_request(require_login)
    app.add_url_rule("/login", view_func=login_page, methods=["GET", "POST"])
    app.add_url_rule("/api/auth/login", view_func=login_api, methods=["POST"])
    app.add_url_rule("/api/auth/register", view_func=register_api, methods=["POST"])
    app.add_url_rule("/api/auth/session", view_func=session_info, methods=["GET"])
    app.add_url_rule("/api/auth/logout", view_func=logout, methods=["POST"])


def local_client(app, name: str = "local-check", role: str = "operator"):
    """Client trong cùng tiến trình cho test và công cụ nghiệm thu; không mở đường đăng nhập qua HTTP."""
    client = app.test_client()
    client.environ_base[LOCAL_USER] = {"name": name, "role": role}
    return client


def migrate_command(args) -> None:
    count = accounts.migrate(users_path())
    key = users_path().with_name("session.key")
    if not key.exists():
        write_private(key, secrets.token_hex(32))
    print(f"Đã nhập {count} tài khoản.")


def invite_command(args) -> None:
    print(accounts.invite(args.hours))


def list_command(args) -> None:
    for name, record in users().items():
        print(name, record["role"])


def role_command(args) -> None:
    set_role(args.name, args.role)
    print(f"Đã đặt quyền {args.role} cho {args.name}")


def remove_command(args) -> None:
    if accounts.enabled():
        with accounts.connection() as db:
            if not db.execute("DELETE FROM users WHERE username=?", (args.name,)).rowcount:
                raise ValueError("Không có người dùng này")
        return
    remaining = users()
    if remaining.pop(args.name, None) is None:
        raise ValueError("Không có người dùng này")
    write_private(users_path(), json.dumps(remaining, indent=2) + "\n")


def add_command(args) -> None:
    password = getpass.getpass("Mật khẩu: ")
    if password != getpass.getpass("Nhập lại: "):
        raise ValueError("Hai lần nhập không khớp")
    save_user(args.name, password, args.role)
    print(f"Đã lưu {args.name}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Quản lý người dùng dashboard")
    commands = parser.add_subparsers(dest="command", required=True)

    def command(name, run, help_text=None):
        added = commands.add_parser(name, help=help_text)
        added.set_defaults(run=run)
        return added

    add = command("add", add_command, "thêm người dùng hoặc đổi mật khẩu")
    add.add_argument("name")
    add.add_argument("--role", choices=ROLES, default="viewer")
    role = command("role", role_command, "đổi quyền, giữ nguyên mật khẩu")
    role.add_argument("name")
    role.add_argument("role", choices=ROLES)
    command("remove", remove_command, "xóa người dùng").add_argument("name")
    command("list", list_command, "liệt kê người dùng")
    command("migrate", migrate_command, "Sao lưu JSON và tạo SQLite mới")
    command("invite", invite_command, "tạo mã mời dùng một lần").add_argument("--hours", type=int, default=24)
    args = parser.parse_args()
    if args.command in ("migrate", "invite") and not accounts.enabled():
        parser.error("Cần đặt MP_DASHBOARD_AUTH_DB")
    if args.command == "invite" and not 1 <= args.hours <= 168:
        parser.error("Thời hạn từ 1 đến 168 giờ")
    try:
        args.run(args)
    except ValueError as exc:
        sys.exit(str(exc))


if __name__ == "__main__":
    main()
