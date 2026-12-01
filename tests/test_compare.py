"""Unit tests for the compare runner (订单对照).

Run from the repository root:

    python3 -m unittest discover -s tests -v
"""

from __future__ import annotations

import threading
import time
import unittest

from webapp.compare import CompareInProgress, CompareRunner
from webapp.pool import Account, SwitchPool


class FakeConn:
    """Answers the handful of statements a compare round issues."""

    def __init__(self, dsn: str, server: "FakeServer") -> None:
        self.dsn = dsn
        self.server = server
        self.closed = False
        self.statements: list[str] = []
        self.info = type("Info", (), {"transaction_status": 0})()
        self._rows: list[tuple] = []

    def execute(self, sql: str, params=None):
        self.statements.append(sql)
        if sql.startswith("SELECT pg_export_snapshot"):
            self._rows = [("00000004-0000002A-1",)]
        elif sql.startswith("SELECT order_no"):
            self._rows = [(no,) for no in sorted(self.server.rows.get(self.dsn, set()))]
        return self

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)

    def commit(self) -> None:
        self.statements.append("COMMIT")

    def rollback(self) -> None:
        self.statements.append("ROLLBACK")

    def close(self) -> None:
        self.closed = True


class FakeServer:
    """Maps DSN -> visible order_nos, tracks concurrent live connections."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.live = 0
        self.max_live = 0
        self.bad_dsns: set[str] = set()
        self.rows: dict[str, set[str]] = {}
        self.conns: list[FakeConn] = []

    def connect(self, dsn: str) -> FakeConn:
        with self.lock:
            self.live += 1
            self.max_live = max(self.max_live, self.live)
        if dsn in self.bad_dsns:
            with self.lock:
                self.live -= 1
            raise RuntimeError(f"password authentication failed for {dsn}")
        conn = FakeConn(dsn, self)
        original_close = conn.close

        def close() -> None:
            if not conn.closed:
                original_close()
                with self.lock:
                    self.live -= 1

        conn.close = close  # type: ignore[method-assign]
        with self.lock:
            self.conns.append(conn)
        return conn


OLD = Account("旧账号", "dsn://old")
NEW = Account("新账号", "dsn://new")


def wait_until(pred, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(0.01)
    return False


class CompareRunnerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.server = FakeServer()
        self.pool = SwitchPool(OLD, size=2, connect=self.server.connect)
        self.runner = CompareRunner(self.pool, OLD, NEW, log=self.pool.log_event)

    def tearDown(self) -> None:
        self.runner.cancel()
        self.pool.close()
        self.runner.join(2)

    def request_and_wait(self):
        rnd = self.runner.request()
        self.assertTrue(
            wait_until(lambda: rnd.view()["status"] in ("done", "failed")),
            "compare round did not resolve in time",
        )
        return rnd.view()

    def test_done_lists_one_sided_orders(self) -> None:
        self.server.rows["dsn://old"] = {"ORD-1", "ORD-2", "ORD-3"}
        self.server.rows["dsn://new"] = {"ORD-2", "ORD-3", "ORD-4"}
        view = self.request_and_wait()
        self.assertEqual(view["status"], "done")
        self.assertEqual(view["old_only"], ["ORD-1"])
        self.assertEqual(view["new_only"], ["ORD-4"])
        self.assertEqual(view["common"], 2)
        self.assertEqual(view["snapshot"], "00000004-0000002A-1")
        self.assertEqual(view["old"], {"account": "旧账号", "ok": True, "count": 3, "error": None})
        self.assertEqual(view["new"]["count"], 3)

    def test_both_sides_share_one_snapshot(self) -> None:
        self.server.rows["dsn://old"] = {"ORD-1"}
        self.server.rows["dsn://new"] = {"ORD-1"}
        view = self.request_and_wait()
        self.assertEqual(view["status"], "done")
        old_conn, new_conn = self.server.conns
        self.assertEqual(old_conn.dsn, "dsn://old")
        self.assertEqual(new_conn.dsn, "dsn://new")
        # Old side exports; new side imports the very same snapshot id, and
        # both run at REPEATABLE READ as required by pg_export_snapshot.
        self.assertIn("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ", old_conn.statements)
        self.assertIn("SELECT pg_export_snapshot()", old_conn.statements)
        self.assertIn("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ", new_conn.statements)
        self.assertIn("SET TRANSACTION SNAPSHOT '00000004-0000002A-1'", new_conn.statements)
        self.assertNotIn("SELECT pg_export_snapshot()", new_conn.statements)

    def test_failed_side_reports_account_and_reason(self) -> None:
        self.server.bad_dsns.add("dsn://new")
        self.server.rows["dsn://old"] = {"ORD-1"}
        view = self.request_and_wait()
        self.assertEqual(view["status"], "failed")
        self.assertTrue(view["old"]["ok"])
        self.assertFalse(view["new"]["ok"])
        self.assertEqual(view["new"]["account"], "新账号")
        self.assertIn("password authentication failed", view["new"]["error"])
        # No diff is produced unless both sides succeed.
        self.assertIsNone(view["old_only"])
        self.assertIsNone(view["new_only"])

    def test_compare_waits_for_slots_and_never_exceeds_two(self) -> None:
        self.server.rows["dsn://old"] = {"ORD-1"}
        self.server.rows["dsn://new"] = {"ORD-2"}
        _c, _a, lease_a = self.pool.acquire("jobA")
        _c, _a, lease_b = self.pool.acquire("jobB")
        rnd = self.runner.request()
        time.sleep(0.1)
        view = rnd.view()
        self.assertEqual(view["status"], "waiting")
        self.assertIsNone(view["old"]["ok"])
        lease_a.release()  # one slot frees: old side proceeds, new side waits
        self.assertTrue(wait_until(lambda: rnd.view()["old"]["ok"] is True))
        self.assertEqual(rnd.view()["status"], "running")
        self.assertIsNone(rnd.view()["new"]["ok"])
        lease_b.release()
        self.assertTrue(wait_until(lambda: rnd.view()["status"] == "done"))
        view = rnd.view()
        self.assertEqual(view["old_only"], ["ORD-1"])
        self.assertEqual(view["new_only"], ["ORD-2"])
        self.assertLessEqual(self.server.max_live, 2)

    def test_only_one_round_at_a_time(self) -> None:
        _c, _a, lease_a = self.pool.acquire("jobA")
        _c, _a, lease_b = self.pool.acquire("jobB")
        rnd = self.runner.request()
        with self.assertRaises(CompareInProgress):
            self.runner.request()
        lease_a.release()
        lease_b.release()
        self.assertTrue(wait_until(lambda: rnd.view()["status"] in ("done", "failed")))
        # After the round resolves a new one is accepted again.
        second = self.runner.request()
        self.assertTrue(
            wait_until(lambda: second.view()["status"] in ("done", "failed"))
        )

    def test_compare_does_not_change_pool_account(self) -> None:
        self.server.rows["dsn://old"] = {"ORD-1"}
        self.server.rows["dsn://new"] = {"ORD-1"}
        view = self.request_and_wait()
        self.assertEqual(view["status"], "done")
        self.assertEqual(self.pool.current_account, OLD)
        _conn, account, lease = self.pool.acquire("inbound")
        self.assertEqual(account, OLD)
        lease.release()

    def test_pool_close_fails_waiting_round(self) -> None:
        _c, _a, lease_a = self.pool.acquire("jobA")
        _c, _a, lease_b = self.pool.acquire("jobB")
        rnd = self.runner.request()
        time.sleep(0.1)
        self.pool.close()
        self.assertTrue(wait_until(lambda: rnd.view()["status"] == "failed"))
        self.assertIn("重置", rnd.view()["old"]["error"])
        lease_a.release()
        lease_b.release()


if __name__ == "__main__":
    unittest.main()
