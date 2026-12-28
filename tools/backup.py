"""Sao lưu MerchantPulse ra ngoài máy bằng restic, và khôi phục vào một stack trống.

    python3.11 -m tools.backup run       # chép database, bucket, SFTP, danh mục Oracle, sổ sự cố
    python3.11 -m tools.backup check     # đọc lại toàn bộ kho và so mã băm
    python3.11 -m tools.backup list
    python3.11 -m tools.backup prune     # giữ 7 ngày, 4 tuần, 6 tháng
    python3.11 -m tools.backup restore   # chỉ vào stack chưa có dữ liệu

Kho và mật khẩu nằm trong docker/.env.backup (mẫu: docker/backup.env.example). restic mã hóa trên máy này trước khi gửi.
docker/.env KHÔNG được chép: mất nó thì không khôi phục được, nên phải cất riêng.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import tempfile
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path

from code_etl.shared.ops import alerts
from tools import local_ops

ROOT = Path(__file__).resolve().parents[1]
IMAGE = "restic/restic:0.20.0@sha256:93999df80d4ac6cb148e82d2ef1fe6a81996f17ff535e772723538211b31555a"
CONFIG = ROOT / "docker/.env.backup"
VERIFIED = "verified"  # chỉ gắn sau khi mọi bước đạt; restore không dùng bản thiếu nhãn này
CATALOG_SQL = ("SELECT metadata_location FROM tabular WHERE deleted_at IS NULL AND metadata_location IS NOT NULL "
               "ORDER BY 1")
# Danh sách của catalog trước Lakekeeper; đổi tên khi chuyển xong, nên còn tên này nghĩa là chưa chuyển
OLD_CATALOG_SQL = "SELECT metadata_location FROM iceberg_tables ORDER BY 1"
MAINTENANCE = "ops_iceberg_maintenance_dag"
# Cờ ETL chép trước, dữ liệu chép sau: khôi phục xong, cờ không bao giờ báo "đã xong" cho dữ liệu chưa có
DATABASES = (("ops", "postgres", "POSTGRES_DB"), ("catalog", "postgres", "ICEBERG_DB"),
             ("airflow", "postgres", "AIRFLOW_DB"), ("core", "postgres-core", "POSTGRES_DB"))
VOLUMES = {"minio": "minio-data", "sftp": "sftp-data"}
DATA_VOLUMES = (*VOLUMES.values(), "postgres-data", "postgres-core-data", "oracle-data")
# Quyền đọc như dashboard vẫn tạo: Airflow (người dùng khác) đọc ngưỡng KPI trong sổ sự cố; mã băm mật khẩu thì kín
LOCAL = {"cases.sqlite3": ("artifacts/workflow/cases.sqlite3", 0o644), "users.json": (".dashboard/users.json", 0o600)}
# Schema của danh mục nằm trong XEPDB1; đăng nhập bằng quyền hệ điều hành nên không có mật khẩu trong tham số lệnh
ORACLE = r"""set -eu
export ORACLE_PDB_SID=XEPDB1
sqlplus -L -S / as sysdba <<'SQL' >/dev/null
WHENEVER SQLERROR EXIT FAILURE
CREATE OR REPLACE DIRECTORY mp_backup AS '/tmp';
SQL
rm -f /tmp/mp_mdm.dmp /tmp/mp_mdm.log
"""


class BackupError(RuntimeError):
    """Lý do dừng, viết cho người vận hành."""


def run(args, *, stdin=None, stdout=subprocess.PIPE):
    done = subprocess.run([str(a) for a in args], stdin=stdin, stdout=stdout, stderr=subprocess.PIPE)
    if done.returncode:
        detail = done.stderr.decode(errors="replace").strip().splitlines()[-5:]
        raise BackupError(f"{' '.join(str(a) for a in args[:3])} lỗi: " + " | ".join(detail))
    return done.stdout.decode() if done.stdout is not None else ""


def config(path=CONFIG):
    if not path.exists():
        raise BackupError(f"Chưa có {path.name}: chép docker/backup.env.example rồi điền kho và mật khẩu")
    if path.stat().st_mode & 0o077:
        raise BackupError(f"{path.name} chứa mật khẩu nhưng người khác đọc được: chmod 600 {path}")
    pairs = (line.split("=", 1) for line in path.read_text().splitlines() if "=" in line and line[:1] != "#")
    values = {key.strip(): value.strip() for key, value in pairs}
    missing = [key for key in ("RESTIC_REPOSITORY", "RESTIC_PASSWORD") if not values.get(key)]
    if missing:
        raise BackupError("Thiếu " + ", ".join(missing) + f" trong {path.name}")
    if values["RESTIC_REPOSITORY"].startswith(("/", ".", "local:")):
        raise BackupError("Kho nằm trên chính máy này nên không cứu được khi hỏng ổ. Dùng s3:, sftp:, rest: hoặc b2:")
    if len(values["RESTIC_PASSWORD"]) < 16:
        raise BackupError("RESTIC_PASSWORD cần ít nhất 16 ký tự")
    if values.get("MP_ALERT_WEBHOOK_URL"):
        os.environ.setdefault("MP_ALERT_WEBHOOK_URL", values["MP_ALERT_WEBHOOK_URL"])
    return values


class Restic:
    def __init__(self, path=CONFIG):
        self.path, self.values = path, config(path)

    def command(self, *args, mounts=(), limit=None):
        command = ["docker", "run", "--rm", "--env-file", self.path, "-v", "merchantpulse-restic-cache:/root/.cache"]
        if network := self.values.get("MP_BACKUP_DOCKER_NETWORK"):
            command += ["--network", network]
        if keys := self.values.get("MP_BACKUP_SSH_DIR"):
            command += ["-v", f"{keys}:/root/.ssh:ro"]
        for source, target, mode in mounts:
            command += ["-v", f"{source}:{target}:{mode}"]
        if limit:
            return [*command, "--entrypoint", "timeout", IMAGE, str(limit), "restic", *args]
        return [*command, IMAGE, *args]

    def __call__(self, *args, mounts=(), limit=None):
        return run(self.command(*args, mounts=mounts, limit=limit))

    def ensure(self):
        # `cat config` chỉ thành công khi kho đã có và đúng mật khẩu; chỉ khởi tạo khi kho thật sự chưa có.
        # Bucket chưa có hoặc máy chủ không trả lời thì restic tự thử lại 15 phút, nên phải giới hạn thời gian
        try:
            self("cat", "config", limit=60)
        except BackupError as error:
            missing = ("repository does not exist", "Is there a repository", "bucket does not exist")
            if not any(text in str(error) for text in missing):
                raise
            self("init")
            print("Đã tạo kho mới")

    def latest(self, snapshot=None):
        found = json.loads(self("snapshots", "--json", *([snapshot] if snapshot else ["--tag", VERIFIED])) or "[]")
        if not found:
            raise BackupError("Kho chưa có bản sao nào đạt kiểm tra")
        chosen = max(found, key=lambda item: item["time"])
        if VERIFIED not in chosen.get("tags", []):
            raise BackupError(f"Bản {chosen['short_id']} chưa đạt kiểm tra nên không dùng để khôi phục")
        return chosen


class Stack:
    def __init__(self, project):
        self.project = project

    def container(self, service, *, running=True):
        ids = run(["docker", "ps", *([] if running else ["-a"]), "-q",
                   "--filter", f"label=com.docker.compose.project={self.project}",
                   "--filter", f"label=com.docker.compose.service={service}",
                   "--filter", "label=com.docker.compose.oneoff=False"]).split()
        if running and len(ids) != 1:
            raise BackupError(f"Cần đúng một container {service} đang chạy trong project {self.project}")
        return ids[0] if ids else None

    def volume(self, name):
        return f"{self.project}_{name}"

    def shell(self, service, script, *, stdin=None, stdout=subprocess.PIPE):
        return run(["docker", "exec", "-i", self.container(service), "bash", "-c", script], stdin=stdin, stdout=stdout)

    def sql(self, database, query):
        return self.shell("postgres", f'psql -qAtX -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "${database}" <<\'SQL\'\n'
                                      f"{query}\nSQL").split("\n")[:-1]


def active_runs(stack):
    return stack.sql("AIRFLOW_DB", "SELECT dag_id FROM dag_run WHERE state = 'running' ORDER BY 1")


def maintenance_since(stack, moment):
    return stack.sql("AIRFLOW_DB", f"SELECT count(*) FROM dag_run WHERE dag_id = '{MAINTENANCE}' "
                                   f"AND start_date IS NOT NULL AND coalesce(end_date, now()) >= '{moment}'") != ["0"]


def catalog_pointers(stack):
    waiting = stack.sql("ICEBERG_DB", "SELECT coalesce(to_regclass('iceberg_tables')::text, '')") != [""]
    return stack.sql("ICEBERG_DB", OLD_CATALOG_SQL if waiting else CATALOG_SQL)


def dump_all(stack, folder):
    """Ghi mọi thứ không phải file bất biến vào `folder` và trả danh sách file kèm mã băm."""
    for name, service, variable in DATABASES:
        with (folder / f"{name}.dump").open("wb") as out:
            stack.shell(service, f'pg_dump -Fc --no-publications -U "$POSTGRES_USER" -d "${variable}"', stdout=out)
    with (folder / "mdm.dmp").open("wb") as out:
        stack.shell("oracle", ORACLE + 'expdp \\"/ as sysdba\\" schemas="$APP_USER" directory=mp_backup '
                                       "dumpfile=mp_mdm.dmp logfile=mp_mdm.log >/dev/null 2>&1 "
                                       "|| { tail -5 /tmp/mp_mdm.log >&2; exit 1; }\n"
                                       "cat /tmp/mp_mdm.dmp; rm -f /tmp/mp_mdm.dmp /tmp/mp_mdm.log", stdout=out)
    for name, (relative, _) in LOCAL.items():
        source = ROOT / relative
        if name.endswith(".sqlite3") and source.exists():
            with closing(sqlite3.connect(source)) as live, closing(sqlite3.connect(folder / name)) as copy:
                live.backup(copy)
        elif source.exists():
            shutil.copyfile(source, folder / name)
    return {f.name: {"bytes": f.stat().st_size, "sha256": hashlib.sha256(f.read_bytes()).hexdigest()}
            for f in sorted(folder.iterdir())}


def missing_metadata(locations, listing):
    """File metadata mà catalog trỏ tới nhưng không có trong bản sao. MinIO lưu mỗi object thành thư mục có xl.meta."""
    saved = {json.loads(line).get("path") for line in listing.splitlines() if line.startswith("{")}
    wanted = {location: "/backup/minio/" + location.split("://", 1)[1] + "/xl.meta" for location in locations}
    return sorted(location for location, path in wanted.items() if path not in saved)


def backup(stack, restic):
    if busy := active_runs(stack):
        raise BackupError("Đang có DAG chạy (" + ", ".join(sorted(set(busy))) + "): đợi xong rồi sao lưu")
    restic.ensure()
    started = datetime.now(UTC).isoformat()
    with tempfile.TemporaryDirectory(prefix="mp-backup-", dir=local_ops.directory()) as temporary:
        folder = Path(temporary)  # TemporaryDirectory tạo với quyền 700
        files = dump_all(stack, folder)
        locations = catalog_pointers(stack)
        manifest = {"started": started, "project": stack.project, "files": files, "tables": locations,
                    "revision": run(["git", "-C", ROOT, "rev-parse", "HEAD"]).strip()}
        (folder / "manifest.json").write_text(json.dumps(manifest, indent=2))
        mounts = [(folder.resolve(), "/backup/dumps", "ro"),
                  *((stack.volume(volume), f"/backup/{name}", "ro") for name, volume in VOLUMES.items())]
        output = restic("backup", "/backup", "--json", "--quiet", "--host", "merchantpulse", mounts=mounts)
    summary = json.loads(output.strip().splitlines()[-1])
    snapshot = summary["snapshot_id"]
    lost = missing_metadata(locations, restic("ls", "--json", snapshot, "--recursive", "/backup/minio"))
    if lost:
        raise BackupError(f"Bản {snapshot[:8]} thiếu metadata của {len(lost)} bảng, ví dụ {lost[0]}")
    if maintenance_since(stack, started):
        raise BackupError(f"{MAINTENANCE} đã chạy trong lúc sao lưu và có thể đã xóa file: chạy lại sao lưu")
    restic("tag", "--add", VERIFIED, snapshot)
    return {"snapshot": restic.latest()["short_id"], "tables": len(locations),
            "bytes_total": summary["total_bytes_processed"], "bytes_added": summary["data_added_packed"],
            "seconds": round(summary["total_duration"], 1)}


def require_empty(stack):
    if ids := run(["docker", "ps", "-q", "--filter", f"label=com.docker.compose.project={stack.project}"]).split():
        raise BackupError(f"Project {stack.project} còn {len(ids)} container đang chạy: chỉ khôi phục vào stack trống")
    existing = set(run(["docker", "volume", "ls", "-q"]).split())
    for name in DATA_VOLUMES:
        volume = stack.volume(name)
        if volume in existing and run(["docker", "run", "--rm", "--entrypoint", "ls", "-v", f"{volume}:/v:ro",
                                       IMAGE, "-A", "/v"]).strip():
            raise BackupError(f"Volume {volume} đã có dữ liệu: khôi phục không bao giờ ghi đè")
    if found := [path for path, _ in LOCAL.values() if (ROOT / path).exists()]:
        raise BackupError("Đã có " + ", ".join(found) + ": dời đi trước khi khôi phục")


def restore_local(restic, chosen, saved):
    for name, (relative, mode) in LOCAL.items():
        if name in saved:
            target = ROOT / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.parent.chmod(0o755 if mode & 0o004 else 0o700)
            target.touch(mode=mode)
            target.write_bytes(subprocess.run([str(a) for a in restic.command("dump", chosen, f"/backup/dumps/{name}")],
                                              check=True, stdout=subprocess.PIPE).stdout)
            target.chmod(mode)


def restore(stack, restic, compose, snapshot=None):
    chosen = restic.latest(snapshot)["id"]
    require_empty(stack)
    manifest = json.loads(restic("dump", chosen, "/backup/dumps/manifest.json"))
    run([*compose, "up", "--no-start"])  # Compose tạo volume để giữ đúng nhãn sở hữu
    restic("restore", chosen, "--target", "/", "--include", "/backup/minio", "--include", "/backup/sftp",
           mounts=[(stack.volume(volume), f"/backup/{name}", "rw") for name, volume in VOLUMES.items()])
    run([*compose, "up", "-d", "--wait", "postgres", "postgres-core", "oracle"])

    def feed(name, service, script):
        with subprocess.Popen([str(a) for a in restic.command("dump", chosen, f"/backup/dumps/{name}")],
                              stdout=subprocess.PIPE) as source:
            stack.shell(service, script, stdin=source.stdout)
        if source.returncode:
            raise BackupError(f"Không đọc được {name} từ bản sao")

    for name, service, variable in DATABASES:
        # Quyền và chủ sở hữu do postgres-accounts đặt lại theo docker/.env ở lần `up` ngay sau đây
        feed(f"{name}.dump", service, 'pg_restore --clean --if-exists --no-owner --no-acl --exit-on-error '
                                      f'--single-transaction -U "$POSTGRES_USER" -d "${variable}"')
    feed("mdm.dmp", "oracle", ORACLE + 'cat > /tmp/mp_mdm.dmp\nimpdp \\"/ as sysdba\\" schemas="$APP_USER" '
                                       "directory=mp_backup dumpfile=mp_mdm.dmp logfile=mp_mdm.log "
                                       "table_exists_action=replace exclude=user >/dev/null 2>&1 "
                                       "|| { grep ORA- /tmp/mp_mdm.log >&2; exit 1; }\n"
                                       "rm -f /tmp/mp_mdm.dmp /tmp/mp_mdm.log")
    restore_local(restic, chosen, manifest["files"])
    return {"snapshot": chosen[:8], "taken": manifest["started"], "revision": manifest["revision"],
            "tables": len(manifest["tables"])}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=["run", "check", "list", "prune", "restore"])
    parser.add_argument("--project", default="merchantpulse_lakehouse", help="tên project Compose")
    parser.add_argument("--snapshot", help="mã bản sao cần khôi phục; bỏ trống thì lấy bản mới nhất đã đạt kiểm tra")
    parser.add_argument("--env-file", type=Path, default=ROOT / "docker/.env")
    parser.add_argument("-f", "--file", action="append", type=Path, help="file Compose thêm, dùng khi restore")
    args = parser.parse_args(argv)
    try:
        restic, stack = Restic(), Stack(args.project)
        with local_ops.lock("backup"):
            if args.action == "run":
                result = backup(stack, restic)
            elif args.action == "check":
                restic("check", "--read-data")
                result = {"check": "đạt", "snapshot": restic.latest()["short_id"]}
            elif args.action == "prune":
                restic("forget", "--tag", VERIFIED, "--keep-daily", "7", "--keep-weekly", "4", "--keep-monthly", "6",
                       "--prune")
                result = {"prune": "xong"}
            elif args.action == "restore":
                compose = ["docker", "compose", "-p", args.project, "--env-file", args.env_file]
                for path in (ROOT / "docker/docker-compose.yml", *(args.file or [])):
                    compose += ["-f", path]
                result = restore(stack, restic, compose, args.snapshot)
            else:
                print(restic("snapshots"))
                return 0
    except Exception as error:
        if args.action in ("run", "check"):
            alerts.send_alert("Sao lưu lỗi", action=args.action, project=args.project, error=type(error).__name__)
        if not isinstance(error, (BackupError, RuntimeError)):
            raise
        print(f"LỖI: {error}")
        return 1
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
