"""Dashboard login, roles and the audited actor."""

import json
import os
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from dashboard import accounts, auth
from dashboard.app import app

PASSWORD = "correct horse battery"
CASE = {"id": "abc", "version": 0, "request_id": "r1", "status": "acknowledged", "owner": "Lan", "run_id": "runA"}
ALERT = [{"payload": json.dumps({"merchant_id": "M1", "incident_id": "abc", "reason": "POS_MISSING_IN_CORE"})}]


class Login(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        files = {"MP_DASHBOARD_USERS": str(self.root / "users.json"), "MP_CASE_DB": str(self.root / "cases.db")}
        env = patch.dict(os.environ, files, MP_DASHBOARD_LOGIN="1")
        env.start()
        self.addCleanup(env.stop)
        self.addCleanup(auth._failures.clear)
        auth.save_user("minh", PASSWORD, "operator")
        auth.save_user("an", PASSWORD, "viewer")
        query = patch("dashboard.app.trino.query", return_value=ALERT)
        query.start()
        self.addCleanup(query.stop)

    def client(self, name=None):
        client = app.test_client()
        if name:
            self.assertEqual(self.login(client, name).status_code, 200)
        return client

    def login(self, client, name, password=PASSWORD):
        return client.post("/api/auth/login", json={"name": name, "password": password})

    def test_every_route_except_the_public_ones_needs_login(self):
        client = self.client()
        for rule in app.url_map.iter_rules():
            if rule.endpoint in auth.PUBLIC:
                continue
            path = rule.rule.replace("<merchant_id>", "M1").replace("<tab>", "overview").replace("<ident>", "M1")
            method = "POST" if "POST" in rule.methods else "GET"
            response = client.open(path, method=method, json={} if method == "POST" else None)
            with self.subTest(path=path):
                self.assertEqual(response.status_code, 401 if path.startswith("/api/") else 302)
        self.assertEqual(client.get("/api/auth/session").json, {"user": None, "registration": False})

    def test_client_cannot_claim_an_identity(self):
        client = self.client()
        forged = {auth.LOCAL_USER: "x", "X-Forwarded-User": "minh", "Authorization": "Bearer "}
        self.assertEqual(client.get("/api/workflow/cases", headers=forged).status_code, 401)
        client.set_cookie("mp_session", "eyJ1c2VyIjoibWluaCJ9.forged.signature")
        self.assertEqual(client.get("/api/workflow/cases").status_code, 401)

    def test_journal_records_the_signed_in_person_not_the_submitted_name(self):
        client = self.client("minh")
        saved = client.post("/api/workflow/cases", json={**CASE, "actor": "an"})
        self.assertEqual(saved.status_code, 200)
        entry = client.get("/api/workflow/cases?id=abc").json["history"][0]
        self.assertEqual((entry["actor"], entry["owner"]), ("minh", "Lan"))

    def test_viewer_reads_but_cannot_write(self):
        client = self.client("an")
        for path in ("cases", "cases?id=abc", "rules"):
            self.assertEqual(client.get("/api/workflow/" + path).status_code, 200)
        for path in ("cases", "preview", "rules"):
            self.assertEqual(client.post("/api/workflow/" + path, json=CASE).status_code, 403)
        self.assertEqual(client.post("/api/auth/logout", json={}).status_code, 200)
        self.assertEqual(client.get("/api/workflow/cases").status_code, 401)

    def check_role_changes(self):
        operator = self.client("minh")
        before = auth.users()["minh"]["password"]
        auth.set_role("minh", "viewer")
        self.assertEqual(auth.users()["minh"]["password"], before)
        self.assertEqual(operator.get("/api/workflow/cases").status_code, 401)
        viewer = self.client("minh")
        self.assertEqual(viewer.get("/api/auth/session").json["user"]["role"], "viewer")
        self.assertEqual(viewer.post("/api/workflow/cases", json=CASE).status_code, 403)
        auth.set_role("minh", "operator")
        self.assertEqual(viewer.get("/api/workflow/cases").status_code, 401)
        self.assertEqual(self.client("minh").post("/api/workflow/cases", json=CASE).status_code, 200)
        for name, role in (("missing", "viewer"), ("minh", "admin")):
            with self.assertRaises(ValueError):
                auth.set_role(name, role)

    def test_role_changes_preserve_password_and_expire_old_sessions(self):
        self.check_role_changes()

    def test_sqlite_role_changes_preserve_password_and_expire_old_sessions(self):
        self.migrate()
        self.check_role_changes()

    def test_password_change_and_removal_end_existing_sessions(self):
        client = self.client("minh")
        auth.save_user("minh", PASSWORD + "2", "operator")
        self.assertEqual(client.get("/api/workflow/cases").status_code, 401)
        client = self.client("an")
        auth.write_private(auth.users_path(), "{}")
        self.assertEqual(client.get("/api/workflow/cases").status_code, 401)

    def test_repeated_failures_are_locked_even_with_the_right_password(self):
        client = self.client()
        for _ in range(auth.MAX_FAILURES):
            self.assertEqual(self.login(client, "minh", "wrong").status_code, 401)
        self.assertEqual(self.login(client, "minh").status_code, 401)
        self.assertEqual(self.login(client, "an").status_code, 200)

    def test_cookie_and_files_are_private(self):
        header = self.login(self.client(), "minh").headers["Set-Cookie"]
        self.assertIn("HttpOnly", header)
        self.assertIn("SameSite=Strict", header)
        self.assertEqual(auth.users_path().stat().st_mode & 0o777, 0o600)
        self.assertNotIn(PASSWORD, auth.users_path().read_text())
        for name, password, role in (("x", PASSWORD, "viewer"), ("lan", "short", "viewer"), ("lan", PASSWORD, "root")):
            with self.assertRaises(ValueError):
                auth.save_user(name, password, role)

    def test_service_token_is_read_only(self):
        token = "t" * 40
        headers = {"Authorization": f"Bearer {token}"}
        client = self.client()
        self.assertEqual(client.get("/api/workflow/cases", headers=headers).status_code, 401)
        with patch.dict(os.environ, MP_DASHBOARD_SERVICE_TOKEN=token):
            self.assertEqual(client.get("/api/workflow/cases", headers=headers).status_code, 200)
            self.assertEqual(client.post("/api/workflow/cases", headers=headers, json=CASE).status_code, 403)
        with patch.dict(os.environ, MP_DASHBOARD_SERVICE_TOKEN="short"):
            headers = {"Authorization": "Bearer short"}
            self.assertEqual(client.get("/api/workflow/cases", headers=headers).status_code, 401)

    def migrate(self):
        original = auth.users()
        env = patch.dict(os.environ, MP_DASHBOARD_AUTH_DB=str(self.root / "auth.db"))
        env.start()
        self.addCleanup(env.stop)
        self.assertEqual(accounts.migrate(auth.users_path()), 2)
        self.assertEqual(auth.users(), original)
        self.assertEqual(next(self.root.glob("users.json.backup-*")).read_bytes(), auth.users_path().read_bytes())
        with self.assertRaises(FileExistsError):
            accounts.migrate(auth.users_path())
        self.assertEqual(self.client("minh").get("/api/auth/session").json["user"]["role"], "operator")

    def test_registration_and_access(self):
        self.migrate()
        token = accounts.invite(1)
        body = {"name": "lan", "password": PASSWORD, "invitation": token}
        client = self.client()

        def post(data):
            return client.post("/api/auth/register", json=data)

        self.assertEqual(post({**body, "role": "operator"}).status_code, 400)
        self.assertEqual(post({**body, "name": "minh"}).status_code, 409)
        self.assertEqual(post({**body, "password": "short"}).status_code, 400)
        self.assertEqual(post({**body, "invitation": accounts.invite(0)}).status_code, 400)
        self.assertEqual(post(body).status_code, 201)
        self.assertEqual(post({**body, "name": "bao"}).status_code, 400)
        self.assertIsNone(client.get("/api/auth/session").json["user"])
        self.assertEqual(self.login(client, "lan").json["user"]["role"], "viewer")
        self.assertEqual(client.post("/api/workflow/cases", json=CASE).status_code, 403)
        with accounts.connection() as db:
            self.assertIsNotNone(db.execute("SELECT last_login_at FROM users WHERE username='lan'").fetchone()[0])
            db.execute("UPDATE users SET is_active=0 WHERE username='lan'")
        self.assertIsNone(client.get("/api/auth/session").json["user"])
        self.assertNotIn(token.encode(), accounts.path().read_bytes())
        self.assertNotIn(PASSWORD.encode(), accounts.path().read_bytes())

    def test_concurrent_redemption(self):
        self.migrate()
        token = accounts.invite(1)

        def register(name):
            return self.client().post("/api/auth/register", json={
                "name": name, "password": PASSWORD, "invitation": token
            }).status_code

        with ThreadPoolExecutor(2) as pool:
            self.assertEqual(sorted(pool.map(register, ["lan", "bao"])), [201, 400])
        self.assertEqual(len(auth.users()), 3)

    def test_cross_origin_writes_are_rejected(self):
        client = self.client("minh")
        for path in ("/login", "/api/auth/register", "/api/auth/logout", "/api/workflow/cases"):
            self.assertEqual(client.post(path, headers={"Origin": "https://other.example"}).status_code, 403)

    def test_server_rendered_login_page(self):
        client = self.client()
        self.assertEqual(client.get("/").headers["Location"], "/login")
        self.assertEqual(client.post("/login", data={"name": "minh", "password": "no"}).status_code, 401)
        self.assertEqual(client.post("/login", data={"name": "minh", "password": PASSWORD}).headers["Location"], "/")
        self.assertEqual(client.get("/").status_code, 200)


class Demo(unittest.TestCase):
    """The default: no login, but only for a browser on the machine that runs the dashboard."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        files = {"MP_DASHBOARD_USERS": folder.name + "/users.json", "MP_CASE_DB": folder.name + "/cases.db"}
        env = patch.dict(os.environ, files)
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop("MP_DASHBOARD_LOGIN", None)
        query = patch("dashboard.app.trino.query", return_value=ALERT)
        query.start()
        self.addCleanup(query.stop)
        self.client = app.test_client()

    def test_opens_and_saves_without_an_account(self):
        self.assertEqual(self.client.get("/").status_code, 200)
        self.assertEqual(self.client.get("/login").headers["Location"], "/")
        user = self.client.get("/api/auth/session").json["user"]
        self.assertEqual(user, {"name": "demo", "role": "operator", "demo": True})
        self.assertEqual(self.client.post("/api/workflow/cases", json={**CASE, "actor": "an"}).status_code, 200)
        entry = self.client.get("/api/workflow/cases?id=abc").json["history"][0]
        self.assertEqual((entry["actor"], entry["owner"]), ("demo", "Lan"))

    def test_other_machines_are_refused(self):
        cases = (
            {"headers": {"Host": "192.168.1.5:8090"}},
            {"headers": {"X-Forwarded-Host": "192.168.1.5:8092"}},
            {"headers": {"X-Forwarded-Host": "rebound.example"}},
            {"environ_base": {"REMOTE_ADDR": "192.168.1.9"}},
        )
        for case in cases:
            for path in ("/api/workflow/cases", "/api/auth/session", "/"):
                with self.subTest(case=case, path=path):
                    response = self.client.get(path, **case)
                    self.assertEqual(response.status_code, 403)
                    self.assertIn("MP_DASHBOARD_LOGIN=1", response.json["error"])
        for host in ("localhost:8092", "127.0.0.1:8092"):
            response = self.client.get("/api/workflow/cases", headers={"X-Forwarded-Host": host})
            self.assertEqual(response.status_code, 200)

    def test_another_site_cannot_write_through_the_browser(self):
        # Without a preflight a page elsewhere can only send these types; the dashboard accepts JSON alone.
        for kind in ("text/plain", "application/x-www-form-urlencoded"):
            response = self.client.post("/api/workflow/cases", data=json.dumps(CASE), content_type=kind)
            self.assertEqual(response.status_code, 400)

    def test_service_token_stays_read_only(self):
        headers = {"Authorization": "Bearer " + "t" * 40}
        with patch.dict(os.environ, MP_DASHBOARD_SERVICE_TOKEN="t" * 40):
            self.assertEqual(self.client.get("/api/workflow/cases", headers=headers).status_code, 200)
            self.assertEqual(self.client.post("/api/workflow/cases", headers=headers, json=CASE).status_code, 403)


if __name__ == "__main__":
    unittest.main()
