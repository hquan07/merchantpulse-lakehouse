"""Tests for cdc service."""

import base64
import copy
import fcntl
import json
import tempfile
import unittest
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from code_etl.streaming.continuous import batch_cutoff, canonical, replay
from code_etl.streaming.contract import TOPIC, digest
from code_etl.streaming.realtime import projection_rows
from tools.cdc.realtime import live, publish
from tools.cdc.realtime_progress import trace
from tools.cdc.realtime_service import atomic, control, cycle, lock, read, start, validate, worker

FIXTURE = Path(__file__).parent / "cdc_payment_event.json"


def record(offset, lsn, *, op="c", amount=12345, status="SUCCESS", timestamp=None):
    fixture = json.loads(FIXTURE.read_text())
    value = fixture["value"]
    value["payload"]["source"].update(lsn=lsn)
    value["payload"]["op"] = op
    after = value["payload"]["after"]
    after.update(amount=base64.b64encode(amount.to_bytes(8, "big", signed=True)).decode(), status=status)
    if timestamp:
        after["event_time"] = timestamp
    if op == "d":
        value["payload"].update(before=after, after=None)
    return dict(
        topic=TOPIC,
        partition=0,
        offset=offset,
        raw_key=json.dumps(fixture["key"]),
        raw_value=None if op == "tombstone" else json.dumps(value),
    )


class PrefixTests(unittest.TestCase):
    def test_batch_retry_reuses_cutoff_and_refuses_changed_identity(self):
        with tempfile.TemporaryDirectory() as folder:
            cfg = dict(checkpoint=folder)
            first = batch_cutoff(cfg, 5, {"sealed": "source"})
            self.assertEqual(first, batch_cutoff(cfg, 5, {"sealed": "source"}))
            with self.assertRaises(ValueError):
                batch_cutoff(cfg, 5, {"sealed": "other"})

    def test_missing_duplicate_partition_and_oversized_prefix_are_blocked(self):
        row = record(0, 100)
        for records, end in (([row], 2), ([row, row], 2), ([row], 501)):
            with self.assertRaises(ValueError):
                replay(records, end, 100, "core_db")
        for field, value in (("offset", 1), ("partition", 1), ("topic", "another")):
            with self.assertRaises(ValueError):
                replay([dict(row, **{field: value})], 1, 100, "core_db")

    def test_boundary_equality_and_latest_lsn_override_old_arrival(self):
        events = [record(0, 100), record(1, 110, op="u", amount=999), record(2, 105, amount=100)]
        result = replay(events, 3, 100, "core_db")
        self.assertEqual(next(iter(result.values()))["amount"], Decimal("9.99"))
        with self.assertRaises(ValueError):
            replay(events, 3, 101, "core_db")

    def test_update_status_amount_window_delete_and_tombstone(self):
        now = datetime(2026, 12, 20, 10, tzinfo=UTC)
        rows = [record(0, 100, timestamp="2026-12-20T09:59:00Z")]
        initial = replay(rows, 1, 100, "core_db")
        self.assertEqual(projection_rows(list(initial.values()), now, now, now)[0]["transaction_count"], 1)
        rows.append(record(1, 110, op="u", amount=999, status="FAILED", timestamp="2026-12-20T09:48:00Z"))
        state = replay(rows, 2, 100, "core_db")
        windows = projection_rows(list(state.values()), now, now, now)
        self.assertEqual([w["transaction_count"] for w in windows], [0, 1, 1])
        self.assertEqual(windows[1]["amount_total"], Decimal("9.99"))
        self.assertEqual(windows[1]["failed_count"], 1)
        rows.extend([record(2, 120, op="d"), record(3, 0, op="tombstone")])
        self.assertEqual(replay(rows, 4, 100, "core_db"), {})

    def test_invalid_envelope_blocks_and_replay_does_not_mutate_input(self):
        rows = [record(0, 100)]
        original = copy.deepcopy(rows)
        self.assertEqual(replay(rows, 1, 100, "core_db"), replay(rows, 1, 100, "core_db"))
        self.assertEqual(rows, original)
        rows[0]["raw_value"] = "{}"
        with self.assertRaises(ValueError):
            replay(rows, 1, 100, "core_db")

    def test_naive_spark_timestamp_equals_aware_source(self):
        a = canonical(dict(event_time=datetime(2026, 12, 20, 10, tzinfo=UTC).replace(tzinfo=None)))
        b = canonical(dict(event_time="2026-12-20T10:00:00Z"))
        self.assertEqual(a, b)


class RollingTests(unittest.TestCase):
    def test_corrections_expiration_and_durable_retry(self):
        from datetime import timedelta

        from code_etl.streaming.rolling import advance

        cutoff = datetime(2026, 12, 20, 10, tzinfo=UTC)
        payment = dict(
            txn_type="PAYMENT", op="c", amount="123.45", status="SUCCESS", event_time=cutoff - timedelta(minutes=2)
        )
        current = {"a": payment, "b": payment}
        state, rows = advance(None, current, cutoff, cutoff, cutoff)
        self.assertEqual(rows[0]["amount_total"], Decimal("246.90"))
        current = {
            "b": dict(payment, op="u", amount="1.01", status="FAILED", event_time=cutoff - timedelta(minutes=10))
        }
        state, rows = advance(json.loads(json.dumps(state)), current, cutoff, cutoff, cutoff)
        self.assertEqual([r["failed_count"] for r in rows], [0, 1, 1])
        self.assertEqual([r["amount_total"] for r in rows], [0, Decimal("1.01"), Decimal("1.01")])
        self.assertEqual(advance(state, current, cutoff, cutoff, cutoff), (state, rows))
        _, expired = advance(state, current, cutoff + timedelta(hours=1), cutoff, cutoff)
        self.assertEqual([r["transaction_count"] for r in expired], [0, 0, 0])
        with self.assertRaises(ValueError):
            advance(state, current, cutoff - timedelta(seconds=1), cutoff, cutoff)
        state["windows"]["15"]["amount_total"] = "500.00"
        with self.assertRaisesRegex(ValueError, "disagreement"):
            advance(state, current, cutoff, cutoff, cutoff)


class ProgressBounds(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.out = Path(self.temp.name)
        self.cutover = {"test": "sealed"}
        self.proof = dict(
            passed=True,
            lag=0,
            session_token="test",
            cutover_sha256=digest(self.cutover),
            kafka_end=10,
            checkpoint={"query_id": "original"},
        )
        (self.out / "cutover.json").write_text(json.dumps(self.cutover))
        self.d = SimpleNamespace(
            out=self.out, s={"token": "test"}, end=Mock(return_value=15), spark=Mock(), kafka=Mock(), pg=Mock()
        )

    def write_proof(self):
        (self.out / "progress-proof.json").write_text(json.dumps(self.proof))

    def test_oversized_delta_or_rewound_broker_never_launches_inspection(self):
        self.write_proof()
        for end in (9, 511):
            self.d.end.return_value = end
            with self.assertRaisesRegex(AssertionError, "Audit delta exceeds bound"):
                trace(self.d)
        self.d.spark.assert_not_called()
        self.d.kafka.assert_not_called()

    def test_wrong_session_or_cutover_cannot_reuse_a_progress_proof(self):
        for key in ("session_token", "cutover_sha256"):
            original = self.proof[key]
            self.proof[key] = "wrong"
            self.write_proof()
            with self.assertRaises(AssertionError):
                trace(self.d)
            self.proof[key] = original
        self.d.spark.assert_not_called()

    def test_changed_query_identity_or_uncommitted_end_never_reads_kafka(self):
        self.write_proof()
        for query, end, message in (("changed", 15, "identity"), ("original", 14, "committed")):
            (self.out / "periodic-audit.json").write_text(
                json.dumps({"checkpoint": {"query_id": query, "end_offset": end}})
            )
            with self.assertRaisesRegex(AssertionError, message):
                trace(self.d)
        self.d.kafka.assert_not_called()


class PublicationLock(unittest.TestCase):
    def test_live_uses_stable_run_ids_and_stops_after_cycle_budget(self):
        with tempfile.TemporaryDirectory() as directory:
            demo = SimpleNamespace(out=Path(directory), pg=Mock())
            proof = {"observed_at": "2026-12-16T00:00:00+00:00", "kafka_end": 10, "lag": 0}
            with (
                patch("tools.cdc.realtime.generate", return_value={"inserted": 5}) as generate,
                patch("tools.cdc.realtime._publish", return_value=proof) as publish,
                patch("time.sleep") as sleep,
            ):
                live(demo, "stable-session", 2, 5, 30)
            self.assertEqual(
                [call.args[1] for call in generate.call_args_list], ["live_stable-session_0", "live_stable-session_1"]
            )
            self.assertEqual(publish.call_count, 2)
            sleep.assert_called_once_with(30)
            self.assertEqual(demo.pg.call_args.args[0], "UPDATE p10.session_guard SET paused=true")

    def test_live_failure_always_returns_generator_to_paused(self):
        with tempfile.TemporaryDirectory() as directory:
            demo = SimpleNamespace(out=Path(directory), pg=Mock())
            with (
                patch("tools.cdc.realtime.generate", side_effect=RuntimeError("source down")),
                patch("tools.cdc.realtime._publish") as publish,
            ):
                with self.assertRaises(RuntimeError):
                    live(demo, "fail-session", 2, 5, 30)
                publish.assert_not_called()
            self.assertEqual(demo.pg.call_args.args[0], "UPDATE p10.session_guard SET paused=true")

    def test_live_invalid_limits_do_not_touch_source(self):
        for session, cycles, count, interval in [("", 2, 5, 30), ("s", 11, 5, 30), ("s", 2, 21, 30), ("s", 2, 5, 0)]:
            with self.assertRaises(ValueError):
                live(None, session, cycles, count, interval)

    def test_concurrent_publisher_is_refused_before_source_pause(self):
        with tempfile.TemporaryDirectory() as directory:
            demo = SimpleNamespace(out=Path(directory))
            with (demo.out / "p10-publisher.lock").open("a") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                with patch("tools.cdc.realtime._publish") as writer:
                    with self.assertRaises(BlockingIOError):
                        publish(demo)
                    writer.assert_not_called()
            with patch("tools.cdc.realtime._publish", return_value="published"):
                self.assertEqual(publish(demo), "published")


class PeriodicService(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.d = SimpleNamespace(out=Path(self.temp.name), pg=Mock(return_value="0"))
        self.state = dict(
            job="job1",
            count=5,
            interval=60,
            max_rows=10,
            max_minutes=60,
            next_cycle=0,
            end_at="2099-01-01T00:00:00+00:00",
        )
        self.proof = dict(observed_at="2026-12-16T00:00:00+00:00", kafka_end=5)
        atomic(self.d.out / "periodic-control.json", {"mode": "running"})
        atomic(self.d.out / "periodic-state.json", self.state)

    def test_limits_reject_unbounded_jobs(self):
        validate("job1", 5, 60, 150, 60)
        for args in [
            ("", 5, 60, 150, 60),
            ("job1", 11, 60, 150, 60),
            ("job1", 5, 59, 150, 60),
            ("job1", 5, 60, 201, 60),
            ("job1", 5, 60, 150, 91),
            ("job1", True, 60, 150, 60),
        ]:
            with self.assertRaises(ValueError):
                validate(*args)

    def test_pause_changes_control_and_source_gate(self):
        with patch("tools.cdc.realtime_service.status", return_value={"desired": "paused"}):
            control(self.d, "paused")
        self.assertEqual(read(self.d.out / "periodic-control.json")["mode"], "paused")
        self.d.pg.assert_called_once_with("UPDATE p10.session_guard SET paused=true")

    def continuous(self):
        self.state.update(continuous=True, hourly_limit=300, max_rows=None, max_minutes=None, end_at=None)
        atomic(self.d.out / "periodic-state.json", self.state)

    def test_continuous_mode_requires_explicit_bounded_hourly_policy(self):
        validate("continuous", 5, 60, None, None, True, 300)
        for hourly in (None, True, 301, 4):
            with self.assertRaises(ValueError):
                validate("continuous", 5, 60, None, None, True, hourly)
        with self.assertRaises(ValueError):
            validate("continuous", 5, 60, 150, 60, True, 300)

    def test_missing_pid_file_cannot_start_a_second_lock_owner(self):
        with lock(self.d.out / "periodic-worker.lock"), patch("tools.cdc.realtime_service.alive", return_value=False):
            with self.assertRaisesRegex(ValueError, "still owns"):
                start(self.d, "job1", 5, 60, None, None, True, 300)

    def test_restart_can_preserve_paused_mode_before_child_starts(self):
        self.continuous()
        self.d.path = self.d.out / "session.json"
        with (
            patch("tools.cdc.realtime_service.alive", return_value=False),
            patch("tools.cdc.realtime_service.configure_policy"),
            patch("tools.cdc.realtime_service.subprocess.Popen", return_value=SimpleNamespace(pid=123)),
        ):
            start(self.d, "job1", 5, 60, None, None, True, 300, initial_mode="paused")
        self.assertEqual(read(self.d.out / "periodic-control.json")["mode"], "paused")

    def test_hourly_cap_pauses_inserts_then_automatically_recovers(self):
        self.continuous()
        with (
            patch("tools.cdc.realtime_service.healthy"),
            patch("tools.cdc.realtime_service.usage", return_value=1000),
            patch("tools.cdc.realtime_service.hourly_usage", side_effect=[300, 295]),
            patch("tools.cdc.realtime_service.generate", return_value={"inserted": 5}) as gen,
            patch("tools.cdc.realtime_service._publish", return_value=self.proof),
        ):
            cycle(self.d, self.state)
            gen.assert_not_called()
            self.assertEqual(self.state["auto_pause_reason"], "hourly_rate_limit")
            self.d.pg.side_effect = lambda query: "t" if "max(created_at)" in query else "0"
            cycle(self.d, self.state)
            gen.assert_called_once()
            self.assertIsNone(self.state["auto_pause_reason"])

    def test_continuous_worker_has_no_expiry_and_remains_stoppable(self):
        self.continuous()
        with patch("tools.cdc.realtime_service.cycle", return_value=False) as step:
            worker(self.d)
        step.assert_called_once()
        self.assertEqual(read(self.d.out / "periodic-state.json")["phase"], "stopped")

    def test_continuous_resume_does_not_require_a_new_job_when_hourly_cap_is_reached(self):
        self.continuous()
        with (
            patch("tools.cdc.realtime_service.alive", return_value=True),
            patch("tools.cdc.realtime_service.status", return_value={}),
        ):
            control(self.d, "running")
        self.assertEqual(read(self.d.out / "periodic-control.json")["mode"], "running")

    def test_paused_cycle_publishes_freshness_without_generating(self):
        atomic(self.d.out / "periodic-control.json", {"mode": "paused"})
        with (
            patch("tools.cdc.realtime_service.healthy"),
            patch("tools.cdc.realtime_service.usage", return_value=0),
            patch("tools.cdc.realtime_service.generate") as gen,
            patch("tools.cdc.realtime_service._publish", return_value=self.proof) as publish,
        ):
            cycle(self.d, self.state)
        gen.assert_not_called()
        publish.assert_called_once()
        self.assertEqual(self.state["next_cycle"], 0)
        self.assertEqual(self.state["last_inserted"], 0)

    def test_cap_blocks_new_rows_but_allows_publication(self):
        with (
            patch("tools.cdc.realtime_service.healthy"),
            patch("tools.cdc.realtime_service.usage", return_value=10),
            patch("tools.cdc.realtime_service.generate") as gen,
            patch("tools.cdc.realtime_service._publish", return_value=self.proof),
        ):
            cycle(self.d, self.state)
        gen.assert_not_called()
        self.assertEqual(self.state["auto_pause_reason"], "job_row_limit")

    def test_publication_failure_reuses_pending_run_at_row_limit(self):
        self.state["max_rows"] = 5
        with (
            patch("tools.cdc.realtime_service.healthy"),
            patch("tools.cdc.realtime_service.usage", return_value=0),
            patch("tools.cdc.realtime_service.generate", return_value={"inserted": 5}) as gen,
            patch("tools.cdc.realtime_service._publish", side_effect=RuntimeError("after source commit")),
        ):
            with self.assertRaises(RuntimeError):
                cycle(self.d, self.state)
            first_id = gen.call_args.args[1]
        self.assertEqual(self.state["next_cycle"], 0)
        self.d.pg.return_value = "1"  # marker exists even though row budget is now reached
        with (
            patch("tools.cdc.realtime_service.healthy"),
            patch("tools.cdc.realtime_service.usage", return_value=5),
            patch("tools.cdc.realtime_service.generate", return_value={"inserted": 0}) as gen,
            patch("tools.cdc.realtime_service._publish", return_value=self.proof),
        ):
            cycle(self.d, self.state)
            self.assertEqual(first_id, gen.call_args.args[1])
        self.assertEqual(self.state["next_cycle"], 1)
        self.assertEqual(self.state["job_rows"], 5)

    def test_stop_does_not_publish_or_generate(self):
        atomic(self.d.out / "periodic-control.json", {"mode": "stopped"})
        with (
            patch("tools.cdc.realtime_service.healthy"),
            patch("tools.cdc.realtime_service.generate") as gen,
            patch("tools.cdc.realtime_service._publish") as publish,
        ):
            self.assertFalse(cycle(self.d, self.state))
            gen.assert_not_called()
            publish.assert_not_called()

    def test_resume_can_recover_a_pending_source_commit_at_budget_limit(self):
        self.state["max_rows"] = 5
        atomic(self.d.out / "periodic-state.json", self.state)
        self.d.pg.return_value = "1"
        with (
            patch("tools.cdc.realtime_service.alive", return_value=True),
            patch("tools.cdc.realtime_service.usage", return_value=5),
            patch("tools.cdc.realtime_service.status", return_value={}),
        ):
            control(self.d, "running")
        self.assertEqual(read(self.d.out / "periodic-control.json")["mode"], "running")

    def test_three_errors_stop_worker_and_pause_source(self):
        tick = iter(range(0, 10000, 100))
        with (
            patch("tools.cdc.realtime_service.cycle", side_effect=RuntimeError("unavailable")) as step,
            patch("tools.cdc.realtime_service.time.monotonic", side_effect=lambda: next(tick)),
        ):
            worker(self.d)
        self.assertEqual(step.call_count, 3)
        self.assertEqual(read(self.d.out / "periodic-state.json")["phase"], "faulted")
        self.assertEqual(self.d.pg.call_args.args[0], "UPDATE p10.session_guard SET paused=true")

    def test_runtime_deadline_never_renews_itself(self):
        self.state["end_at"] = "2000-01-01T00:00:00+00:00"
        atomic(self.d.out / "periodic-state.json", self.state)
        with patch("tools.cdc.realtime_service.cycle") as step:
            worker(self.d)
        step.assert_not_called()
        state = read(self.d.out / "periodic-state.json")
        self.assertEqual(state["phase"], "runtime_limit")
        self.assertEqual(state["end_at"], self.state["end_at"])


if __name__ == "__main__":
    unittest.main()
