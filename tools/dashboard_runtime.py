"""Keep local dashboard startup aligned with its accounts, source and API."""

import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import time
from pathlib import Path
from urllib.request import urlopen

from tools import local_ops as ops


def configure(web):
    os.environ.setdefault("MP_DASHBOARD_LOGIN", "1")
    os.environ.setdefault("DASHBOARD_PRODUCTION", "1")
    if any(os.environ[key] not in ("0", "1") for key in ("MP_DASHBOARD_LOGIN", "DASHBOARD_PRODUCTION")):
        raise RuntimeError("MP_DASHBOARD_LOGIN và DASHBOARD_PRODUCTION phải là 0 hoặc 1")
    os.environ.setdefault("MP_DASHBOARD_USERS", str(Path(".dashboard/users.json").resolve()))
    if "MP_DASHBOARD_AUTH_DB" not in os.environ and Path(".dashboard/auth.sqlite3").is_file():
        os.environ["MP_DASHBOARD_AUTH_DB"] = str(Path(".dashboard/auth.sqlite3").resolve())
    if os.environ["MP_DASHBOARD_LOGIN"] == "1":
        from dashboard import auth

        try:
            records = auth.users()
        except (OSError, ValueError, sqlite3.Error) as error:
            raise RuntimeError(
                "Không đọc được kho tài khoản dashboard. Kiểm tra MP_DASHBOARD_AUTH_DB/USERS."
            ) from error
        if not records:
            raise RuntimeError("Chưa có tài khoản. Chạy .venv/bin/python -m dashboard.auth add TEN --role operator")
        if not os.getenv("MP_DASHBOARD_SECRET_KEY") and not auth.users_path().with_name("session.key").is_file():
            raise RuntimeError("Thiếu session.key của kho tài khoản. Khôi phục khóa phiên trước khi chạy dashboard.")
    os.environ.setdefault("MP_DASHBOARD_ORIGIN", f"http://127.0.0.1:{web}")


def fingerprint(api):
    root = Path("frontend")
    files = [root / name for name in (
        "package.json", "package-lock.json", "next.config.ts", "tsconfig.json", "postcss.config.mjs", ".nvmrc",
    )]
    for name in ("src", "public"):
        files.extend(p for p in (root / name).rglob("*") if p.is_file())
    digest = hashlib.sha256(f"dashboard-build-v1:{api}".encode())
    for path in sorted(files):
        if path.is_file():
            digest.update(str(path.relative_to(root)).encode() + b"\0" + path.read_bytes() + b"\0")
    return digest.hexdigest()


def build_current(revision):
    root = Path("frontend/.next-production")
    try:
        stamp = json.loads((root / "merchantpulse-build.json").read_text())
        return (
            stamp["revision"] == revision
            and stamp["build_id"] == (root / "BUILD_ID").read_text().strip()
            and (root / "routes-manifest.json").is_file()
        )
    except (OSError, ValueError, KeyError, TypeError):
        return False


def prepare_build(api, revision):
    if build_current(revision):
        return
    root = Path("frontend/.next-production")
    previous = ops.directory() / f"dashboard-build-{time.time_ns()}"
    if root.exists():
        root.rename(previous)
    print("Đang build dashboard theo mã nguồn và cấu hình API hiện tại…", flush=True)
    try:
        subprocess.run(
            ["npm", "run", "build"], cwd="frontend", check=True,
            env=dict(os.environ, DASHBOARD_PRODUCTION="1", NODE_ENV="production",
                     API_INTERNAL_URL=api, MP_DASHBOARD_BUILD_ID=revision),
        )
        build_id = (root / "BUILD_ID").read_text().strip()
        if not build_id or not (root / "routes-manifest.json").is_file():
            raise RuntimeError("Build dashboard chưa hoàn tất")
        (root / "merchantpulse-build.json").write_text(json.dumps(dict(revision=revision, build_id=build_id)))
    except Exception:
        if root.exists():
            shutil.rmtree(root)
        if previous.exists():
            previous.rename(root)
        raise


def session_matches(origin):
    try:
        with urlopen(origin + "/api/auth/session", timeout=5) as response:
            data = json.load(response)
        if os.environ["MP_DASHBOARD_LOGIN"] == "0":
            return data.get("user", {}).get("demo") is True
        return (
            data.get("user", "missing") is None
            and data.get("registration") is bool(os.getenv("MP_DASHBOARD_AUTH_DB"))
        )
    except (OSError, ValueError, TypeError, AttributeError):
        return False


def web_matches(origin, revision):
    try:
        with urlopen(origin + "/overview", timeout=5) as response:
            return response.headers.get("X-MerchantPulse-Build") == revision
    except OSError:
        return False
