"""Order reconciliation ("对照") between the two configured accounts.

When the operator sees the two accounts disagree about the order list, they
start a compare round from the drill page.  A round queries ``order_no`` from
``orders`` twice:

* once connected as the *old* account's PostgreSQL role, and
* once connected as the *new* account's role,

both inside the **same committed snapshot**: the old-side transaction exports
its snapshot (``pg_export_snapshot``) and the new-side transaction imports it
(``SET TRANSACTION SNAPSHOT``), so both sides read exactly the same committed
data.  Whatever differs afterwards is purely a visibility difference between
the two roles (e.g. row-level security), which is what the drill reproduces.

Pool interaction
----------------
* Compare connections are borrowed through the shared two-slot pool
  (``SwitchPool.acquire(..., account=...)``), so a round competes for slots
  with inbound jobs and switch probes.  While it waits, the page keeps
  polling its stage, and suspended jobs can still be committed or rolled
  back to free slots.
* The round pins the configured accounts explicitly; it never changes the
  pool's current account, so inbound jobs still follow the switch state.
* Only one round runs at a time; a second request is rejected until the
  current round resolves.
"""

from __future__ import annotations

import re
import threading
import time
from collections import deque
from typing import Any, Callable, Optional

from .pool import Account, Lease, PoolClosed, SwitchPool

# Snapshot ids come from our own server (e.g. "00000004-0000002A-1"); validate
# before interpolating into SET TRANSACTION SNAPSHOT, which takes no params.
_SNAPSHOT_RE = re.compile(r"^[0-9A-Fa-f-]{1,64}$")

_ORDER_NO_SQL = "SELECT order_no FROM orders ORDER BY order_no"


class CompareInProgress(RuntimeError):
    """A compare round is already waiting for slots or running."""


def _side(account_label: str) -> dict:
    return {"account": account_label, "ok": None, "count": None, "error": None}


class CompareRound:
    """One reconciliation round.  Mutated by the runner thread, read by polls."""

    def __init__(self, round_id: int, old: Account, new: Account) -> None:
        self.id = round_id
        self._lock = threading.Lock()
        self.status = "waiting"  # waiting | running | done | failed
        self.stage = "排队等待连接名额"
        self.old = _side(old.label)
        self.new = _side(new.label)
        self.snapshot_id: Optional[str] = None
        self.old_only: Optional[list[str]] = None
        self.new_only: Optional[list[str]] = None
        self.common: Optional[int] = None
        self.requested_at = time.time()
        self.resolved_at: Optional[float] = None

    def update(self, **fields: Any) -> None:
        with self._lock:
            for key, value in fields.items():
                setattr(self, key, value)

    def update_side(self, side: str, **fields: Any) -> None:
        with self._lock:
            getattr(self, side).update(fields)

    def view(self) -> dict:
        with self._lock:
            return {
                "id": self.id,
                "status": self.status,
                "stage": self.stage,
                "old": dict(self.old),
                "new": dict(self.new),
                "snapshot": self.snapshot_id,
                "old_only": self.old_only,
                "new_only": self.new_only,
                "common": self.common,
                "requested_at": self.requested_at,
                "resolved_at": self.resolved_at,
            }


class CompareRunner:
    """Runs compare rounds one at a time against a SwitchPool."""

    def __init__(
        self,
        pool: SwitchPool,
        old_account: Account,
        new_account: Account,
        log: Optional[Callable[[str, str], None]] = None,
    ) -> None:
        self._pool = pool
        self._old = old_account
        self._new = new_account
        self._log = log or (lambda kind, message: None)
        self._lock = threading.Lock()
        self._seq = 0
        self._rounds: deque[CompareRound] = deque(maxlen=20)
        self._active: Optional[CompareRound] = None
        self._thread: Optional[threading.Thread] = None
        self._cancelled = False

    # ------------------------------------------------------------------ public

    def request(self) -> CompareRound:
        """Start a round; raises CompareInProgress while one is unresolved."""
        with self._lock:
            if self._cancelled:
                raise PoolClosed("application is shutting down")
            if self._active is not None and self._active.status in (
                "waiting",
                "running",
            ):
                raise CompareInProgress(
                    f"对照 #{self._active.id} 仍在进行（{self._active.stage}）"
                )
            self._seq += 1
            rnd = CompareRound(self._seq, self._old, self._new)
            self._rounds.append(rnd)
            self._active = rnd
            self._thread = threading.Thread(
                target=self._run, args=(rnd,), name=f"compare-{rnd.id}", daemon=True
            )
            self._thread.start()
        self._log(
            "compare-accepted",
            f"受理对照 #{rnd.id}：{self._old.label} ↔ {self._new.label}，"
            "两边共用同一份已提交快照",
        )
        return rnd

    def current_view(self) -> Optional[dict]:
        with self._lock:
            rnd = self._active
        return rnd.view() if rnd is not None else None

    def cancel(self) -> None:
        """Reject further rounds; the running thread unblocks on pool close."""
        with self._lock:
            self._cancelled = True

    def join(self, timeout: float = 2.0) -> None:
        with self._lock:
            thread = self._thread
        if thread is not None:
            thread.join(timeout=timeout)

    # ------------------------------------------------------------------ worker

    def _run(self, rnd: CompareRound) -> None:
        lease_old: Optional[Lease] = None
        lease_new: Optional[Lease] = None
        conn_old: Any = None
        conn_new: Any = None
        old_rows: Optional[list[str]] = None
        new_rows: Optional[list[str]] = None
        snapshot_id: Optional[str] = None
        try:
            # ---- old side: borrow a slot as the old role, export the snapshot.
            rnd.update(stage=f"等待连接名额（{self._old.label}）")
            try:
                conn_old, _account, lease_old = self._pool.acquire(
                    f"对照#{rnd.id}·{self._old.label}", timeout=None, account=self._old
                )
                rnd.update(status="running", stage=f"{self._old.label} 导出共享快照并查询订单号")
                # First statement on a fresh connection: psycopg prepends BEGIN,
                # so this sets the level for the transaction it just opened.
                conn_old.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                snapshot_id = str(conn_old.execute("SELECT pg_export_snapshot()").fetchone()[0])
                if not _SNAPSHOT_RE.match(snapshot_id):
                    raise RuntimeError(f"快照号格式异常：{snapshot_id!r}")
                old_rows = _fetch_order_nos(conn_old)
                rnd.update(snapshot_id=snapshot_id)
                rnd.update_side("old", ok=True, count=len(old_rows))
            except BaseException as exc:  # noqa: BLE001 - reported on the page
                rnd.update_side("old", ok=False, error=_friendly(exc))

            # ---- new side: borrow the other slot as the new role, import the
            # snapshot exported above (the old transaction is still open).
            rnd.update(stage=f"等待连接名额（{self._new.label}）")
            try:
                conn_new, _account, lease_new = self._pool.acquire(
                    f"对照#{rnd.id}·{self._new.label}", timeout=None, account=self._new
                )
                rnd.update(stage=f"{self._new.label} 导入共享快照并查询订单号")
                conn_new.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                if snapshot_id is not None:
                    conn_new.execute(f"SET TRANSACTION SNAPSHOT '{snapshot_id}'")
                new_rows = _fetch_order_nos(conn_new)
                rnd.update_side("new", ok=True, count=len(new_rows))
            except BaseException as exc:  # noqa: BLE001 - reported on the page
                rnd.update_side("new", ok=False, error=_friendly(exc))

            # ---- verdict: only a double success on the shared snapshot diffs.
            view = rnd.view()
            if view["old"]["ok"] and view["new"]["ok"] and snapshot_id is not None:
                old_set, new_set = set(old_rows or []), set(new_rows or [])
                rnd.update(
                    status="done",
                    stage="对照完成",
                    old_only=sorted(old_set - new_set),
                    new_only=sorted(new_set - old_set),
                    common=len(old_set & new_set),
                    resolved_at=time.time(),
                )
                view = rnd.view()
                self._log(
                    "compare-done",
                    f"对照 #{rnd.id} 完成（快照 {snapshot_id}）：共同 {view['common']} 笔，"
                    f"仅{self._old.label} {len(view['old_only'])} 笔，"
                    f"仅{self._new.label} {len(view['new_only'])} 笔",
                )
            else:
                reasons = []
                for side in ("old", "new"):
                    info = view[side]
                    if info["ok"] is False:
                        reasons.append(f"{info['account']}：{info['error']}")
                    elif info["ok"] is None:
                        reasons.append(f"{info['account']}：未执行")
                rnd.update(status="failed", stage="对照失败", resolved_at=time.time())
                self._log(
                    "compare-failed",
                    f"对照 #{rnd.id} 失败：{'；'.join(reasons) or '未知原因'}",
                )
        finally:
            for conn in (conn_new, conn_old):
                if conn is not None:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
            for lease in (lease_new, lease_old):
                if lease is not None:
                    lease.release()


def _fetch_order_nos(conn: Any) -> list[str]:
    rows = conn.execute(_ORDER_NO_SQL).fetchall()
    return [str(row[0]) for row in rows]


def _friendly(exc: BaseException) -> str:
    if isinstance(exc, PoolClosed):
        return "演练已重置或应用关闭"
    text = str(exc).strip().splitlines()
    return text[0] if text else exc.__class__.__name__
