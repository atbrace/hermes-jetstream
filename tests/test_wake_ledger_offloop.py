"""Ledger-gate regressions: a wake receipt's physical commit must not own the loop.

Both tests run the real pipeline over a real SQLite ledger and wrap a pause gate
around the first physical commit after dispatch, without changing any SQL. The
gate schedules an owner-loop callback from inside the commit and answers only
once that callback has run: pre-gate code commits inline, so the callback can
only run after the write returns and these tests fail (the stall that froze the
gateway loop). The release test additionally pins the refusal ordering: while
the claim-release DELETE is paused the msg is NOT yet nacked and the row is
still readable; the NAK goes out only once the row is durably gone.
"""
from __future__ import annotations

import asyncio
from contextlib import closing
import sqlite3
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "plugin"))

from hermes_jetstream.ledger import WakeLedger, WakeLedgerIO
from hermes_jetstream.wake import WakePipeline

KEY = "PROOF:proof-consumer:41"


class Msg:
    """Fake delivery with read-your-writes receipts: every ack/nak records the
    durable row state as an INDEPENDENT connection sees it at that moment."""
    data = b'{"data":{"kind":"fixture"}}'

    def __init__(self, read_state, delivered=1):
        self.read_state = read_state
        self.metadata = SimpleNamespace(stream="PROOF", consumer="proof-consumer",
                                        sequence=SimpleNamespace(stream=41),
                                        num_delivered=delivered)
        self.acks = []
        self.naks = []
        self.terms = []

    async def ack(self):
        self.acks.append(self.read_state())

    async def nak(self):
        self.naks.append(self.read_state())

    async def term(self):
        self.terms.append(self.read_state())


class CommitPause:
    """Proxy a real sqlite3.Connection; pause the first commit while armed."""

    def __init__(self, connection, loop, armed, probe, hold=False):
        self.connection = connection
        self.loop = loop
        self.armed = armed
        self.probe = probe
        self.hold = hold
        self.entered = threading.Event()
        self.resume = threading.Event()
        self.probe_answered = None

    def __getattr__(self, name):
        return getattr(self.connection, name)

    def commit(self):
        if self.armed() and self.probe_answered is None:
            pong = threading.Event()

            def fire():
                try:
                    self.probe()
                finally:
                    pong.set()

            self.loop.call_soon_threadsafe(fire)
            if self.hold:
                self.entered.set()
                if not self.resume.wait(5):
                    raise AssertionError("test did not resume the paused commit")
            self.probe_answered = pong.wait(2.0)
        return self.connection.commit()


class OffLoopLedgerGate(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="wake-offloop-")
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "wake-claims.db"
        self.route = SimpleNamespace(name="proof", subject="proof.wake", rate_per_min=100,
                                     min_interval_s=0, prompt="Wake {seq}",
                                     max_payload_chars=500)

    def read_state(self):
        with closing(sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True, timeout=.5)) as c:
            return c.execute("SELECT status FROM wake_claims WHERE dedupe_key=?", (KEY,)).fetchone()

    async def test_owner_callback_answers_while_completion_commit_is_paused(self):
        ledger = WakeLedger(self.path)
        self.addCleanup(ledger.close)
        dispatch_states = []
        observed = []

        async def dispatch(_route, _prompt):
            dispatch_states.append(self.read_state())

        msg = Msg(self.read_state)
        gate = CommitPause(
            ledger._db, asyncio.get_running_loop(),
            armed=lambda: bool(dispatch_states),
            probe=lambda: observed.append((self.read_state(), list(msg.acks))))
        ledger._db = gate
        pipe = WakePipeline(["proof.wake"], ledger, dispatch, "proof", "proof-nonce")
        self.assertEqual(await pipe.handle_message(msg, self.route), "dispatched")
        self.assertTrue(gate.probe_answered,
                        "independent owner-loop callback could not run until the "
                        "wake completion commit returned (ledger owns the loop)")
        self.assertEqual(observed, [(("claimed",), [])])  # probe ran mid-commit, pre-ack
        self.assertEqual(msg.acks, [("done",)])            # ack after the durable row
        self.assertEqual(self.read_state(), ("done",))
        self.assertEqual(dispatch_states, [("claimed",)])

    async def test_paused_refused_claim_release_naks_only_after_the_row_is_gone(self):
        ledger = WakeLedger(self.path)
        self.addCleanup(ledger.close)
        dispatched = []

        async def dispatch(_route, _prompt):
            dispatched.append(self.read_state())
            return "retry_refused"                        # durable refusal (busy/draining)

        msg = Msg(self.read_state, delivered=1)           # below max_deliver: nack path
        gate = CommitPause(
            ledger._db, asyncio.get_running_loop(),
            armed=lambda: bool(dispatched), probe=lambda: None, hold=True)
        ledger._db = gate
        pipe = WakePipeline(["proof.wake"], ledger, dispatch, "proof", "proof-nonce")
        delivery = asyncio.create_task(pipe.handle_message(msg, self.route))
        await asyncio.get_running_loop().run_in_executor(None, gate.entered.wait)
        self.assertEqual(msg.naks, [])                    # no NAK while the write is owed
        self.assertEqual(self.read_state(), ("claimed",))  # DELETE not yet committed
        gate.resume.set()
        self.assertEqual(await delivery, "retry_refused")
        self.assertTrue(gate.probe_answered,
                        "independent owner-loop callback could not run until the "
                        "claim-release commit returned (ledger owns the loop)")
        self.assertEqual(msg.naks, [None])                # NAK carries a gone row
        self.assertIsNone(self.read_state())              # row durably gone before NAK
        self.assertEqual(dispatched, [("claimed",)])


class LedgerGateCustody(unittest.IsolatedAsyncioTestCase):
    """The gate keeps custody across cancellation and close (physical return first)."""

    async def test_cancelled_write_blocks_close_until_physical_return(self):
        io = WakeLedgerIO()
        entered, release = threading.Event(), threading.Event()
        order = []

        def slow():
            entered.set()
            release.wait(5)
            order.append("slow-finished")

        task = asyncio.create_task(io.call(slow))
        await asyncio.get_running_loop().run_in_executor(None, entered.wait)
        task.cancel()
        async def closing():
            await io.close(lambda: order.append("close"))
        close_task = asyncio.create_task(closing())
        await asyncio.sleep(0.05)
        self.assertEqual(order, [])                     # close cannot overtake the write
        release.set()
        with self.assertRaises(asyncio.CancelledError):
            await task
        await close_task
        self.assertEqual(order, ["slow-finished", "close"])
        with self.assertRaises(RuntimeError):
            await io.call(lambda: None)                  # closed is terminal


if __name__ == "__main__":
    unittest.main(verbosity=2)
