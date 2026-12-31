"""Rules about the code itself: facts written in two places must agree, and every name must point at something real."""

import ast
import json
import re
import subprocess
import unittest
from io import BytesIO
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.parse import unquote

import yaml

from code_etl.ops.refresh_changed_gold import DAILY, SKIPPED, dependent_configs
from code_etl.ops.validate_batch import SERVING_VIEWS
from code_etl.shared.business.definitions import BIZ_TZ, HISTORY_START_DATE
from code_etl.shared.utils import trino
from code_etl.shared.utils.job_files import gold_tables
from code_etl.shared.utils.yaml_loader import load_job_specs
from dashboard.producer import WORKER_MODULE
from tools.cdc.sandbox import SOURCE_PASSWORD, SOURCE_USER

ROOT = Path(__file__).resolve().parents[1]
PACKAGES = ("airflow", "code_etl", "dashboard", "data_generator", "tools", "tests")
SOURCES = {path: path.read_text() for package in PACKAGES for path in sorted((ROOT / package).rglob("*.py"))}
TOOL_PATH = re.compile(r"tools/[a-z_/0-9]+\.(?:py|yml|sh|cjs)")
TOOL_MODULE = re.compile(r"-m (tools(?:\.[a-z_0-9]+)+)")
LINK = re.compile(r"\]\((?!https?:|mailto:)([^)\s]+)\)")
# Tracked files only: private notes may sit next to them in docs/
DOCUMENTS = {
    ROOT / name: (ROOT / name).read_text()
    for name in subprocess.check_output(["git", "ls-files", "-z", "*.md"], cwd=ROOT, text=True).split("\0")
    if name and (ROOT / name).exists()
}


def frozen(path):
    """Records of a tagged release, and the table of old names, name tools that no longer exist here."""
    name = str(path.relative_to(ROOT))
    return name in ("CHANGELOG.md", "release/README.md") or name.startswith(
        ("release/v0.1.0/", "release/v0.2.0/ACCEPTANCE")
    )


def anchors(text):
    """GitHub's anchor for every heading outside code blocks."""
    headings = re.findall(r"^#+ +(.+)$", re.sub(r"^ *```.*?^ *```", "", text, flags=re.M | re.S), re.M)
    return {re.sub(r"[^\w\- ]", "", heading.strip().lower()).replace(" ", "-") for heading in headings}


def module_file(name):
    """The file of a project module such as tools.cdc.sandbox; None when it does not exist."""
    base = ROOT / name.replace(".", "/")
    return next((path for path in (base.with_suffix(".py"), base / "__init__.py") if path.exists()), None)


def defined_names(tree):
    names = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
            names.add(node.id)
        elif isinstance(node, (ast.FunctionDef, ast.ClassDef)):
            names.add(node.name)
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            names.update(alias.asname or alias.name for alias in node.names)
    return names


class References(unittest.TestCase):
    """Many imports here are inside functions or run only in a container, so no other test notices a broken one."""

    @classmethod
    def setUpClass(cls):
        cls.trees = {path: ast.parse(text) for path, text in SOURCES.items()}
        cls.names = {path: defined_names(tree) for path, tree in cls.trees.items()}

    def imported(self, module, name):
        if (ROOT / module.replace(".", "/") / name).is_dir() or module_file(f"{module}.{name}"):
            return True
        source = module_file(module)
        return source is not None and name in self.names[source]

    def test_imports_exist(self):
        project = ("code_etl", "dashboard", "data_generator", "tools")
        broken = [
            f"{path.relative_to(ROOT)}:{node.lineno} {node.module}.{alias.name}"
            for path, tree in self.trees.items()
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom) and node.module and node.module.split(".")[0] in project
            for alias in node.names
            if not self.imported(node.module, alias.name)
        ]
        self.assertEqual(broken, [])

    def test_named_tools_exist(self):
        texts = SOURCES | {path: text for path, text in DOCUMENTS.items() if not frozen(path)}
        broken = [
            f"{path.relative_to(ROOT)}: {name}"
            for path, text in texts.items()
            for name in [*TOOL_PATH.findall(text), *TOOL_MODULE.findall(text)]
            if not ((ROOT / name).exists() if "/" in name else module_file(name))
        ]
        self.assertEqual(broken, [])
        self.assertIsNotNone(module_file(WORKER_MODULE))

    def test_document_links_exist(self):
        broken = []
        for path, text in DOCUMENTS.items():
            for target in LINK.findall(text):
                name, _, anchor = target.partition("#")
                file = (path.parent / unquote(name)).resolve() if name else path
                if not file.exists():
                    broken.append(f"{path.relative_to(ROOT)}: {target}")
                elif anchor and file in DOCUMENTS and unquote(anchor) not in anchors(DOCUMENTS[file]):
                    broken.append(f"{path.relative_to(ROOT)}: {target} (heading)")
        self.assertEqual(broken, [])

    def test_no_personal_paths(self):
        found = [str(path.relative_to(ROOT)) for path, text in DOCUMENTS.items() if re.search(r"/home/\w", text)]
        self.assertEqual(found, [])


class SharedFacts(unittest.TestCase):
    def test_time_zone_is_written_once(self):
        allowed = {
            "code_etl/shared/business/definitions.py",  # the definition
            "code_etl/streaming/payment_txn.py",  # hashed by CDC backups, so it stays as it is
            "tools/benchmark/spark_trial.py",  # runs in a container without the project
            "tools/acceptance/capture_source.py",  # runs as a bare script
        }
        found = {str(path.relative_to(ROOT)) for path, text in SOURCES.items()
                 if BIZ_TZ in text and path.parent != ROOT / "tests"}
        self.assertEqual(found, allowed)

    def test_frontend_time_zone(self):
        source = ROOT / "frontend/src"
        found = {str(path.relative_to(source)): path.read_text().count(BIZ_TZ)
                 for path in source.rglob("*.ts*") if BIZ_TZ in path.read_text()}
        self.assertEqual(found, {"lib/format.ts": 1})

    def test_seed_calendar(self):
        config = yaml.safe_load((ROOT / "data_generator/config.yml").read_text())
        self.assertEqual(config["start_date"], HISTORY_START_DATE)

    def test_every_gold_table_is_served(self):
        self.assertEqual(sorted(SERVING_VIEWS.values()), sorted(gold_tables()))

    def test_changed_payments_refresh_every_dependent_gold_table(self):
        tables = {spec.config: spec for spec in load_job_specs("gold")}
        configs = dependent_configs()
        self.assertEqual({tables[config].table_id for config in configs} | {SKIPPED},
                         {spec.table_id for spec in tables.values()})
        self.assertEqual(configs[0], DAILY)
        done = set()
        for config in configs:
            needed = {source for source in tables[config].source_tables if source.startswith("gold.")}
            self.assertLessEqual(needed, done, config)
            done.add(tables[config].table_id)

    def test_cdc_sandbox_account(self):
        source = yaml.safe_load((ROOT / "tools/cdc/integration.yml").read_text())["services"]["pg"]["environment"]
        self.assertEqual((source["POSTGRES_USER"], source["POSTGRES_PASSWORD"]), (SOURCE_USER, SOURCE_PASSWORD))


class TrinoStatement(unittest.TestCase):
    """The protocol every Trino caller shares."""

    URL = "http://trino.test:8080"

    def run_against(self, answers, **options):
        """(requests sent, statement); `answers` are page bodies or exceptions, in order."""
        sent, answers = [], iter(answers)

        def respond(request, timeout):
            sent.append((request.get_method(), request.full_url))
            if request.get_method() == "DELETE":
                return BytesIO()
            answer = next(answers)
            if isinstance(answer, Exception):
                raise answer
            return BytesIO(json.dumps(answer).encode())

        for target, replacement in (("urlopen", respond), ("time.sleep", lambda seconds: None)):
            patcher = patch.object(trino.time, "sleep", replacement) if "." in target else patch.object(
                trino, target, replacement)
            patcher.start()
            self.addCleanup(patcher.stop)
        return sent, trino.Statement(self.URL, "SELECT 1", {}, **options)

    @staticmethod
    def busy(code=503):
        return HTTPError("http://trino.test", code, "busy", {}, None)

    @staticmethod
    def page(number):
        return {"nextUri": f"http://internal-name:9999/v1/statement/executing/{number}"}

    def test_a_page_is_asked_again_but_a_statement_is_never_sent_twice(self):
        sent, statement = self.run_against([self.page(1), self.busy(), {"data": [[1]]}], retries=2)
        self.assertEqual(len(list(statement.pages())), 2)
        self.assertEqual([method for method, _ in sent], ["POST", "GET", "GET"])
        sent, statement = self.run_against([self.busy()], retries=2)
        with self.assertRaises(HTTPError):
            list(statement.pages())
        self.assertEqual([method for method, _ in sent], ["POST"])

    def test_only_the_configured_server_is_contacted(self):
        sent, statement = self.run_against([self.page(1), {}])
        list(statement.pages())
        self.assertTrue(all(url.startswith(self.URL + "/v1/statement") for _, url in sent))
        _, statement = self.run_against([{"nextUri": "http://trino.test:8080/ui/login"}])
        with self.assertRaises(trino.TrinoError) as caught:
            list(statement.pages())
        self.assertEqual(caught.exception.name, "INVALID_CONTINUATION")

    def test_an_abandoned_statement_is_cancelled(self):
        sent, statement = self.run_against([self.page(1), self.page(2)])
        pages = statement.pages()
        next(pages)
        pages.close()
        self.assertEqual(sent[-1], ("DELETE", self.URL + "/v1/statement/executing/1"))
        sent, statement = self.run_against([self.page(1), {"error": {"errorName": "SYNTAX_ERROR", "message": "no"}}])
        with self.assertRaises(trino.TrinoError):
            list(statement.pages())
        self.assertNotIn("DELETE", [method for method, _ in sent])  # Trino has already stopped it

    def test_byte_budget(self):
        _, statement = self.run_against([{"data": [["x" * 200]]}], max_bytes=100)
        with self.assertRaisesRegex(ValueError, "byte budget"):
            list(statement.pages())


if __name__ == "__main__":
    unittest.main()
