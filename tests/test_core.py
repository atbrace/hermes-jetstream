"""Unit tests: pure core (subject policy, envelope, ledger, wake pipeline, config).
stdlib unittest only — runs anywhere, no nats/gateway imports (LAN-hermetic gate)."""
from __future__ import annotations

import asyncio
import json
import os
import sys
import tempfile
import threading
import time
import types
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "plugin"))

from hermes_jetstream.subject import subject_matches, matches_any, SubjectPolicy, validate_subject_literal
from hermes_jetstream.envelope import (build_envelope, is_self_origin, render_prompt,
                                       find_secret_like, parse_envelope, GATEWAY_NONCE)
from hermes_jetstream.ledger import WakeLedger
from hermes_jetstream.wake import WakePipeline
from hermes_jetstream.config import Settings, WakeRoute
from hermes_jetstream.hooks import pick_fields, _TAPS
from hermes_jetstream.tools import _run_async, _on_bus_loop, BusLoopGone


class BusLoopHop(unittest.TestCase):
    """Gateway worker thread has no loop -> _run_async's asyncio.run makes a foreign
    loop where bus-bound futures never resolve. _on_bus_loop must hop onto bus.loop."""

    class _FakeBus:
        """Fake live bus: real background loop, publish returns a future bound to it."""
        connected = True

        def __init__(self, loop):
            self._loop = loop

        @property
        def loop(self):
            return self._loop

        async def publish(self, subject, body, headers=None):
            fut = self._loop.create_future()  # bound to the BUS loop, like nats-py's ack future

            def _resolve():
                fut.set_result("ACK")
            self._loop.call_later(0.05, _resolve)
            return await fut

    def setUp(self):
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self.loop.run_forever, daemon=True)
        self.thread.start()

    def tearDown(self):
        self.loop.call_soon_threadsafe(self.loop.stop)
        self.thread.join(timeout=2)
        self.loop.close()

    def test_worker_thread_hops_and_completes_fast(self):
        # The measured failure shape: no running loop in this thread -> asyncio.run
        # in _run_async -> bus future lives on another loop -> 5.00s timeout.
        bus = self._FakeBus(self.loop)
        t0 = time.monotonic()
        box = {}

        def worker():  # gateway tool handler thread: no event loop
            box["r"] = _run_async(_on_bus_loop(bus, lambda: bus.publish("x.y", b"p", None)))

        th = threading.Thread(target=worker)
        th.start()
        th.join(timeout=5)
        self.assertEqual(box.get("r"), "ACK")
        self.assertLess(time.monotonic() - t0, 1.0, "cross-loop hop must not stall")

    def test_same_loop_awaits_directly(self):
        bus = self._FakeBus(self.loop)

        async def drive():  # already on the bus loop -> no hop needed
            return await _on_bus_loop(bus, lambda: bus.publish("x.y", b"p", None))

        self.assertEqual(asyncio.run_coroutine_threadsafe(drive(), self.loop).result(5),
                         "ACK")

    def test_lost_loop_raises_for_ephemeral_fallback(self):
        class Dead:
            connected = True
            loop = None
        with self.assertRaises(BusLoopGone):
            asyncio.run(_on_bus_loop(Dead(), lambda: None))


class SubjectMatches(unittest.TestCase):
    def test_exact(self):
        self.assertTrue(subject_matches("a.b.c", "a.b.c"))
        self.assertFalse(subject_matches("a.b.c", "a.b"))

    def test_star(self):
        self.assertTrue(subject_matches("a.b.c", "a.*.c"))
        self.assertFalse(subject_matches("a.b.c.d", "a.*.c"))
        self.assertFalse(subject_matches("a.b", "a.*.c"))

    def test_gt(self):
        self.assertTrue(subject_matches("a.b.c", "a.>"))
        self.assertTrue(subject_matches("a.b", "a.>"))
        self.assertFalse(subject_matches("a", "a.>"))      # > requires at least one token after
        self.assertFalse(subject_matches("x.a.b", "a.>"))

    def test_policy_default_deny(self):
        p = SubjectPolicy([])
        self.assertFalse(p.allows("anything"))
        self.assertFalse(p.allows(""))
        q = SubjectPolicy(["hermes.>", "ci.result"])
        self.assertTrue(q.allows("hermes.session.start"))
        self.assertTrue(q.allows("ci.result"))
        self.assertFalse(q.allows("other.webhook.push"))

    def test_no_wildcard_publish(self):
        with self.assertRaises(ValueError):
            validate_subject_literal("hermes.>", "publish")
        with self.assertRaises(ValueError):
            validate_subject_literal("a.*.c", "publish")
        validate_subject_literal("a.b.c", "publish")


class WakeRouteSubjectHash(unittest.TestCase):
    """'#' is a LITERAL token in NATS, never a wildcard: a wake subject
    carrying it can only ever match a literal '#' publish, i.e. a silently
    dead route. The parser must refuse the load (estate incident est-hyvwo.17:
    a haus.gh.# route sat delivered=0 for days looking deployed)."""

    def test_hash_subject_refused(self):
        with self.assertRaises(ValueError):
            WakeRoute.from_dict({"name": "r", "subject": "a.b.#"})
        with self.assertRaises(ValueError):
            WakeRoute.from_dict({"name": "r", "subject": "a.#.closed"})

    def test_star_gt_literal_still_load(self):
        for s in ("a.b.*", "a.b.>", "a.b.c"):
            WakeRoute.from_dict({"name": "r", "subject": s})


class Envelope(unittest.TestCase):
    def test_self_origin(self):
        env = build_envelope("test", {"x": 1}, profile="homelab", session_id="s1")
        self.assertTrue(is_self_origin(env, GATEWAY_NONCE, "homelab"))
        self.assertFalse(is_self_origin(env, GATEWAY_NONCE, "other-profile"))
        self.assertFalse(is_self_origin(env, "deadbeef00", "homelab"))
        self.assertFalse(is_self_origin({"no": "origin"}, GATEWAY_NONCE, "homelab"))

    def test_render_single_brace_only(self):
        out = render_prompt("on {subject}: {payload} seq {seq}", subject="a.b",
                            payload={"k": [1, 2]}, seq=7)
        self.assertEqual(out, 'on a.b: {"k":[1,2]} seq 7')
        # attribute traversal not honored: {payload.__class__} stays literal
        out2 = render_prompt("{payload.__class__}", subject="s", payload={}, seq=1)
        self.assertEqual(out2, "{payload.__class__}")
        self.assertEqual(render_prompt("at {ts}", subject="s", payload={"ts": 12.5}, seq=1), "at 12.5")
        self.assertEqual(render_prompt("at {ts}", subject="s", payload={"no_ts": 1}, seq=1), "at ")

    def test_truncation(self):
        out = render_prompt("{payload}", subject="s", payload="x" * 5000, seq=1, max_payload_chars=100)
        self.assertLess(len(out), 130)
        self.assertTrue(out.endswith("…[truncated]"))

    def test_secret_detector(self):
        self.assertIsNotNone(find_secret_like({"note": "key sk-abcdefghijklmnopqrstuvwx"}))
        self.assertIsNotNone(find_secret_like("-----BEGIN RSA PRIVATE KEY-----"))
        self.assertIsNone(find_secret_like({"status": "green", "run": 42}))

    def test_parse_envelope_garbage(self):
        self.assertIsNone(parse_envelope(b"not json"))
        self.assertIsNone(parse_envelope(b"[1,2]"))  # list not dict
        self.assertEqual(parse_envelope(b'{"a": 1}'), {"a": 1})


class Ledger(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.ledger = WakeLedger(Path(self.tmp) / "t.db", reclaim_after_s=10)

    def test_claim_complete_duplicate(self):
        self.assertTrue(self.ledger.claim("k1", "r"))
        self.ledger.complete("k1")
        self.assertFalse(self.ledger.claim("k1"))  # done -> deduped

    def test_inflight_not_reclaimable_until_age(self):
        now = time.time()
        self.assertTrue(self.ledger.claim("k2", "r", now=now))
        self.assertFalse(self.ledger.claim("k2", "r", now=now + 5))   # in flight
        self.assertTrue(self.ledger.claim("k2", "r", now=now + 11))   # reclaimed

    def test_prune(self):
        now = time.time()
        self.ledger.claim("k3", "r", now=now)
        self.ledger.complete("k3", now=now)
        self.ledger.claim("k4", "r", now=now)  # still CLAIMED — prune must never eat in-flight rows
        self.assertEqual(self.ledger.prune(older_than_s=1, now=now + 2), 1)
        self.assertFalse(self.ledger.claim("k4", now=now + 3))  # row survived prune -> still deduped in flight
        self.assertTrue(self.ledger.claim("k4", now=now + 9999))  # and reclaimable once stale


class FakeMsg:
    def __init__(self, data: bytes, seq=1, stream="hermes", consumer="c", attempt=1):
        self.data = data
        self._md = (stream, consumer, seq, attempt)
        self.acked = False
        self.naked = False
        self.naked_delay = None
        self.terminaled = False

    @property
    def metadata(self):  # nats-py: metadata is a property, not a method
        stream, consumer, seq, attempt = self._md
        return types.SimpleNamespace(
            stream=stream, consumer=consumer, num_delivered=attempt,
            sequence=types.SimpleNamespace(stream=seq, consumer=seq))

    async def ack(self):
        self.acked = True

    async def nak(self, delay=None):
        self.naked = True
        self.naked_delay = delay

    async def term(self):
        self.terminaled = True


class WakePipelineGuards(unittest.TestCase):
    def _pipe(self, dispatch=None, nonce="NONCE1", profile="p"):
        route = WakeRoute(name="r1", subject="ci.result", rate_per_min=10)
        return WakePipeline(
            subscribe_allowed=["ci.>"],
            ledger=WakeLedger(Path(tempfile.mkdtemp()) / "l.db"),
            dispatch=dispatch or (lambda r, p: asyncio.sleep(0)),
            profile_name=profile, nonce=nonce), route

    def run_async(self, coro):
        return asyncio.run(coro)

    def test_self_origin_skipped(self):
        pipe, route = self._pipe()
        env = build_envelope("x", {}, profile="p")  # nonce == this process
        msg = FakeMsg(__import__("json").dumps(env).encode())
        self.assertEqual(self.run_async(pipe.handle_message(msg, route)), "dispatched")  # nonce differs below
        env["origin"]["nonce"] = "NONCE1"
        msg2 = FakeMsg(__import__("json").dumps(env).encode())
        self.assertEqual(self.run_async(pipe.handle_message(msg2, route)), "skipped_self_origin")
        self.assertTrue(msg2.acked)

    def test_duplicate_skipped(self):
        pipe, route = self._pipe()
        m1 = FakeMsg(b'{"data": 1}', seq=42)
        self.assertEqual(self.run_async(pipe.handle_message(m1, route)), "dispatched")
        m2 = FakeMsg(b'{"data": 1}', seq=42)
        self.assertEqual(self.run_async(pipe.handle_message(m2, route)), "skipped_duplicate")

    def test_redelivery_after_crash_claims_ledger(self):
        """Redelivery on the REAL nats-py shape (metadata is a property, num_delivered):
        first delivery dispatches+acks+claims; redelivery must skip AND the wake_claims
        row must exist — a dead dedupe key writes no row (rowcount is the proof)."""
        import sqlite3
        db = Path(tempfile.mkdtemp()) / "l.db"
        route = WakeRoute(name="r", subject="ci.result")
        pipe = WakePipeline(["ci.>"], WakeLedger(db),
                            lambda r, p: asyncio.sleep(0), "p", "N")
        m1 = FakeMsg(b'{"data": 1}', seq=77, attempt=1)
        self.assertEqual(self.run_async(pipe.handle_message(m1, route)), "dispatched")
        self.assertTrue(m1.acked)
        m2 = FakeMsg(b'{"data": 1}', seq=77, attempt=2)   # server redelivery, num_delivered=2
        self.assertEqual(self.run_async(pipe.handle_message(m2, route)), "skipped_duplicate")
        with sqlite3.connect(db) as c:
            n, status = c.execute(
                "SELECT COUNT(*), MAX(status) FROM wake_claims WHERE dedupe_key LIKE '%:77'"
            ).fetchone()
        self.assertEqual(n, 1)          # non-empty dedupe key -> the claim row exists
        self.assertEqual(status, "done")

    def test_rate_throttle_sheds_acked(self):
        route = WakeRoute(name="burst", subject="ci.result", rate_per_min=1)
        pipe = WakePipeline(["ci.>"],
                            WakeLedger(Path(tempfile.mkdtemp()) / "l.db"),
                            lambda r, p: asyncio.sleep(0), "p", "N")
        msg1 = FakeMsg(b"{}", seq=1)
        msg2 = FakeMsg(b"{}", seq=2)
        v1 = self.run_async(pipe.handle_message(msg1, route))
        v2 = self.run_async(pipe.handle_message(msg2, route))
        self.assertEqual(v1, "dispatched")
        self.assertEqual(v2, "shed")
        self.assertTrue(msg2.acked and not msg2.naked)  # shed = ack + drop, never naked

    def test_dispatch_failure_leaves_unacked(self):
        pipe, route = self._pipe(dispatch=lambda r, p: _boom())
        msg = FakeMsg(b"{}", seq=99)
        with self.assertRaises(RuntimeError):
            self.run_async(pipe.handle_message(msg, route))

    def test_burst_beyond_bucket_sheds_acked(self):
        """Storm gate: 10 msgs at rate 3/min -> exactly 3 dispatched; every excess
        shed (acked + dropped, same as the coalesced path), nothing left naked."""
        route = WakeRoute(name="storm", subject="ci.result", rate_per_min=3)
        pipe = WakePipeline(["ci.>"],
                            WakeLedger(Path(tempfile.mkdtemp()) / "l.db"),
                            lambda r, p: asyncio.sleep(0), "p", "N")
        msgs = [FakeMsg(b"{}", seq=i) for i in range(1, 11)]
        verdicts = [self.run_async(pipe.handle_message(m, route)) for m in msgs]
        self.assertEqual(verdicts.count("dispatched"), 3)
        self.assertEqual(verdicts.count("shed"), 7)
        self.assertTrue(all(v in ("dispatched", "shed") for v in verdicts))
        self.assertTrue(all(m.acked and not m.naked for m in msgs))  # everything acked

    def test_route_subject_outside_allowlist_acks_skip(self):
        """Config-drift guard: a route whose subject no longer matches subscribe_allowed
        must ack+skip, not redeliver forever."""
        route = WakeRoute(name="orphan", subject="other.thing")
        pipe = WakePipeline(["ci.>"], WakeLedger(Path(tempfile.mkdtemp()) / "l.db"),
                            lambda r, p: asyncio.sleep(0), "p", "N")
        msg = FakeMsg(b"{}", seq=1)
        self.assertEqual(self.run_async(pipe.handle_message(msg, route)), "skipped_not_allowed")
        self.assertTrue(msg.acked)

    def test_garbage_envelope_dispatches_raw_payload(self):
        """Non-JSON body is not an envelope: the wake still fires with the raw bytes as
        payload (rendered via str) — malformed events must not wedge the consumer."""
        seen = []
        route = WakeRoute(name="raw", subject="ci.result")
        pipe = WakePipeline(["ci.>"], WakeLedger(Path(tempfile.mkdtemp()) / "l.db"),
                            lambda r, p: seen.append(p) or asyncio.sleep(0), "p", "N")
        msg = FakeMsg(b"hello-not-json", seq=8)
        self.assertEqual(self.run_async(pipe.handle_message(msg, route)), "dispatched")
        self.assertIn("hello-not-json", seen[0])
        self.assertTrue(msg.acked)

    def test_bucket_refills_over_time(self):
        """Token bucket earns back at rate_per_min/60 per second: drained to 0 then 3s
        elapse at rate 60/min = exactly 3 tokens — three dispatches, a 4th sheds."""
        route = WakeRoute(name="refill", subject="ci.result", rate_per_min=60)
        pipe = WakePipeline(["ci.>"], WakeLedger(Path(tempfile.mkdtemp()) / "l.db"),
                            lambda r, p: asyncio.sleep(0), "p", "N")
        self.assertEqual(self.run_async(pipe.handle_message(FakeMsg(b"{}", seq=1), route)), "dispatched")
        b = pipe._buckets[route.name]
        b.tokens = 0.0
        b.updated = time.time() - 3           # 3s at 60/min = +3 tokens
        verdicts = [self.run_async(pipe.handle_message(FakeMsg(b"{}", seq=s), route))
                    for s in (2, 3, 4)]
        self.assertEqual(verdicts, ["dispatched", "dispatched", "dispatched"])
        self.assertEqual(self.run_async(pipe.handle_message(FakeMsg(b"{}", seq=5), route)), "shed")

    def test_ack_after_dispatch_crash_redelivers(self):
        """Claim-then-ack: a dispatch crash leaves the msg unacked (server redelivers)
        AND the ledger claim dead — after reclaim the same stream seq dispatches again.
        A completed run never re-dispatches (covered by test_duplicate_skipped)."""
        import time as _t
        db = Path(tempfile.mkdtemp()) / "l.db"
        ledger = WakeLedger(db)
        route = WakeRoute(name="r", subject="ci.result")
        pipe = lambda disp: WakePipeline(["ci.>"], ledger, disp, "p", "N")
        msg = FakeMsg(b"{}", seq=7)
        with self.assertRaises(RuntimeError):
            self.run_async(pipe(lambda r, p: _boom()).handle_message(msg, route))
        self.assertFalse(msg.acked)                       # redelivery will happen
        m2 = FakeMsg(b"{}", seq=7)
        self.assertEqual(self.run_async(pipe(lambda r, p: asyncio.sleep(0))
                                         .handle_message(m2, route)), "skipped_duplicate")
        # simulate owner death + reclaim window, then redelivery must dispatch
        import sqlite3
        with sqlite3.connect(db) as c:
            c.execute("UPDATE wake_claims SET claimed_at=? WHERE 1", (_t.time() - 9999,))
            c.commit()
        m3 = FakeMsg(b"{}", seq=7)
        self.assertEqual(self.run_async(pipe(lambda r, p: asyncio.sleep(0))
                                        .handle_message(m3, route)), "dispatched")
        self.assertTrue(m3.acked)                         # ack AFTER dispatch accepted


class DurableAckGate(unittest.TestCase):
    """sys-ifgh0t.8: the ack gates on a DURABLE admission status from dispatch.
    A retryable refusal (busy/draining) nacks and releases the claim so redelivery
    is not eaten as skipped_duplicate; legacy None dispatches stay ackable."""

    def run_async(self, coro):
        return asyncio.run(coro)

    def _pipe(self, dispatch, db):
        route = WakeRoute(name="gate", subject="ci.result")
        return WakePipeline(["ci.>"], WakeLedger(db, reclaim_after_s=900),
                            dispatch, "p", "N"), route

    def test_refusal_nacks_and_redelivery_cleanly_reclaims(self):
        """Kill-window before admission: dispatch refuses durably -> msg nacked (not
        acked), claim released; the SAME event id redelivered right away re-dispatches
        (no skipped_duplicate swallow inside reclaim_after_s) and then acks once."""
        db = Path(tempfile.mkdtemp()) / "l.db"
        pipe, route = self._pipe(lambda r, p: "retry_refused", db)
        m1 = FakeMsg(b"{}", seq=11)
        self.assertEqual(self.run_async(pipe.handle_message(m1, route)), "retry_refused")
        self.assertTrue(m1.naked and not m1.acked)        # redelivery, not ack
        self.assertIsNone(m1.naked_delay)                 # server backoff owns pacing

        dispatched = []
        pipe2, _ = self._pipe(lambda r, p: dispatched.append(p) or "accepted", db)
        m2 = FakeMsg(b"{}", seq=11)
        self.assertEqual(self.run_async(pipe2.handle_message(m2, route)), "dispatched")
        self.assertTrue(m2.acked)
        self.assertEqual(len(dispatched), 1)              # one effect, no duplicate

    def test_completed_run_redelivery_no_duplicate_effects(self):
        """Kill-window around ack: dispatch accepted, crash before ack lands -> the
        ledger row is done, so redelivery of the SAME event id acks+skips."""
        db = Path(tempfile.mkdtemp()) / "l.db"
        pipe, route = self._pipe(lambda r, p: "accepted", db)
        self.assertEqual(self.run_async(pipe.handle_message(FakeMsg(b"{}", seq=12), route)),
                         "dispatched")
        hits = []
        pipe2, _ = self._pipe(lambda r, p: hits.append(1) or "accepted", db)
        m2 = FakeMsg(b"{}", seq=12)
        self.assertEqual(self.run_async(pipe2.handle_message(m2, route)), "skipped_duplicate")
        self.assertTrue(m2.acked)
        self.assertEqual(hits, [])                        # no duplicate effects

    def test_legacy_none_status_is_ackable(self):
        """None (pre-gate dispatcher) is ackable — the only legacy ackable status;
        no dispatcher in repo or core emits any other."""
        db = Path(tempfile.mkdtemp()) / "l.db"
        pipe, route = self._pipe(lambda r, p: None, db)
        m = FakeMsg(b"{}", seq=20)
        self.assertEqual(self.run_async(pipe.handle_message(m, route)), "dispatched")
        self.assertTrue(m.acked)

    def test_final_delivery_refusal_records_lost(self):
        """Refusal on the last allowed delivery: no nack into the void — the loss is
        recorded (ledger 'lost' row, route 'lost' counter, msg termed), hjs-xq5 shape
        (sys-ifgh0t.8 review)."""
        import sqlite3
        db = Path(tempfile.mkdtemp()) / "l.db"
        pipe, route = self._pipe(lambda r, p: "retry_refused", db)
        m = FakeMsg(b"{}", seq=13, attempt=pipe.max_deliver)
        self.assertEqual(self.run_async(pipe.handle_message(m, route)), "lost")
        self.assertTrue(m.terminaled and not m.naked and not m.acked)
        self.assertGreaterEqual(pipe.stats[route.name]["lost"], 1)
        row = sqlite3.connect(db).execute(
            "SELECT status FROM wake_claims WHERE dedupe_key='hermes:c:13'").fetchone()
        self.assertEqual(row[0], "lost")

    def test_refusal_redelivery_on_min_interval_route_redispatches(self):
        """Refusal rolls back this delivery's guard spend: on a min_interval_s>0 route
        the 1s-backoff redelivery must re-dispatch, not be acked as 'coalesced' —
        the swallowed-wake defect re-entering through the coalescing door."""
        db = Path(tempfile.mkdtemp()) / "l.db"
        route = WakeRoute(name="gap", subject="ci.result", min_interval_s=120)
        refused, hits = [True], []

        def disp(r, p):
            if refused[0]:
                return "retry_refused"
            hits.append(p)
            return "accepted"

        pipe = WakePipeline(["ci.>"], WakeLedger(db, reclaim_after_s=900), disp, "p", "N")
        m1 = FakeMsg(b"{}", seq=14)
        self.assertEqual(self.run_async(pipe.handle_message(m1, route)), "retry_refused")
        refused[0] = False
        m2 = FakeMsg(b"{}", seq=14)  # same event, redelivered immediately at backoff step 1
        self.assertEqual(self.run_async(pipe.handle_message(m2, route)), "dispatched")
        self.assertTrue(m2.acked)
        self.assertEqual(len(hits), 1)  # one effect, no duplicate


class _GatewayStub:
    """Stub gateway modules so adapter._dispatch builds without hermes (same shape
    as AdapterRollback/SweepClock in test_runtime_wake)."""

    class Event:
        def __init__(self, **kw):
            self.__dict__.update(kw)

    class MessageType:
        TEXT = "text"

    def __enter__(self):
        import types
        self._saved = {}
        for name, attrs in {
            "gateway": {},
            "gateway.config": {"Platform": lambda *a, **k: "jetstream"},
            "gateway.platforms": {},
            "gateway.platforms.base": {"BasePlatformAdapter": type(
                "B", (), {"__init__": lambda s, c, p: None,
                          "handle_message": lambda s, e: s._message_handler(e)})},
            "gateway.platforms.event": {"MessageEvent": _GatewayStub.Event,
                                        "MessageType": _GatewayStub.MessageType},
        }.items():
            self._saved[name] = sys.modules.get(name)
            mod = types.ModuleType(name)
            for k, v in attrs.items():
                setattr(mod, k, v)
            sys.modules[name] = mod
        return self

    def __exit__(self, *exc):
        import hermes_jetstream.adapter as ad
        for name, prev in self._saved.items():
            if prev is None:
                del sys.modules[name]
            else:
                sys.modules[name] = prev
        ad._ACTIVE_CLASS.clear()


class AdapterAdmissionStatus(unittest.TestCase):
    """sys-ifgh0t.8: adapter._dispatch reports whether the gateway DURABLY admitted
    the event (the BasePlatformAdapter._gateway_accepted contract) instead of
    silently swallowing refusals."""

    def _adapter(self):
        from hermes_jetstream.adapter import build_adapter
        a = build_adapter(object(), Settings())
        a.build_source = lambda **kw: object()
        return a

    def test_refusal_maps_to_retry_refused(self):
        with _GatewayStub():
            a = self._adapter()
            async def handler(event):
                pass                      # never marks _gateway_accepted
            a._message_handler = handler
            self.assertEqual(asyncio.run(a._dispatch(WakeRoute(name="r", subject="ci.x"), "p")),
                             "retry_refused")

    def test_durable_admission_maps_to_accepted(self):
        with _GatewayStub():
            a = self._adapter()
            async def handler(event):
                event._gateway_accepted = True   # BasePlatformAdapter's real signal
            a._message_handler = handler
            self.assertEqual(asyncio.run(a._dispatch(WakeRoute(name="r", subject="ci.x"), "p")),
                             "accepted")


class WakeExtras(unittest.TestCase):
    """hjs-530 coverage gaps: min_interval_s coalescing (acked-loss path explicit),
    event-job route flow at the pipeline seam, and the FakeMsg shape audit."""

    def run_async(self, coro):
        return asyncio.run(coro)

    def _pipe(self, dispatch, **route_kw):
        route = WakeRoute(name="hjs530", subject="ci.result", **route_kw)
        pipe = WakePipeline(["ci.>"],
                            WakeLedger(Path(tempfile.mkdtemp()) / "l.db"),
                            dispatch, "p", "N")
        return pipe, route

    def test_min_interval_coalesces_acked_and_recovers(self):
        """min_interval_s=60: 1st dispatches, 2nd inside the window returns 'coalesced'
        AND is ACKED (lossy by design — no ledger claim, so the event is gone), and a
        redelivery of the SAME seq still acks coalesced (the coalesce skip runs before
        claim). After the window the route dispatches again."""
        import sqlite3
        db = Path(tempfile.mkdtemp()) / "l.db"
        route = WakeRoute(name="coop", subject="ci.result", min_interval_s=60)
        pipe = WakePipeline(["ci.>"], WakeLedger(db),
                            lambda r, p: asyncio.sleep(0), "p", "N")
        m1 = FakeMsg(b'{"n": 1}', seq=1)
        m2 = FakeMsg(b'{"n": 2}', seq=2)
        m2b = FakeMsg(b'{"n": 2}', seq=2)          # redelivery of the coalesced seq
        self.assertEqual(self.run_async(pipe.handle_message(m1, route)), "dispatched")
        self.assertEqual(self.run_async(pipe.handle_message(m2, route)), "coalesced")
        self.assertTrue(m2.acked and not m2.naked)  # coalesced = ack + drop, never naked
        self.assertEqual(self.run_async(pipe.handle_message(m2b, route)), "coalesced")
        with sqlite3.connect(db) as c:              # lossy proof: coalesced seq wrote NO claim row
            rows = {r[0] for r in c.execute(
                "SELECT dedupe_key FROM wake_claims").fetchall()}
        self.assertTrue(any(k.endswith(":1") for k in rows))
        self.assertFalse(any(k.endswith(":2") for k in rows))
        # window expiry without sleeping 60s: rewind the interval clock
        pipe._buckets[route.name].min_seen = time.time() - 61
        m3 = FakeMsg(b'{"n": 3}', seq=3)
        self.assertEqual(self.run_async(pipe.handle_message(m3, route)), "dispatched")

    def test_event_job_route_roundtrip(self):
        """from_dict round-trips job/profile (the event-job fields) and clamps junk."""
        r = WakeRoute.from_dict({"name": "nightly", "subject": "ci.result",
                                 "job": " rotate-db ", "profile": "homelab",
                                 "min_interval_s": -5})
        self.assertEqual(r.job, "rotate-db")
        self.assertEqual(r.profile, "homelab")
        self.assertEqual(r.durable, "jetstream-nightly")
        self.assertEqual(r.min_interval_s, 0.0)     # negative clamped to 0
        plain = WakeRoute.from_dict({"name": "a", "subject": "x.y"})
        self.assertEqual((plain.job, plain.profile), ("", ""))




async def _boom():
    raise RuntimeError("dispatch down")


class WatchabilityStats(unittest.TestCase):
    """hjs-htk: every pipeline verdict is counted and clocked, so a session can ask
    'is my watch alive?' from plugin-owned surfaces alone (docs/BATTLE-TEST.md)."""

    def run_async(self, coro):
        return asyncio.run(coro)

    def _pipe(self, dispatch=None, rate=10):
        route = WakeRoute(name="st", subject="ci.result", rate_per_min=rate)
        pipe = WakePipeline(["ci.>"], WakeLedger(Path(tempfile.mkdtemp()) / "l.db"),
                            dispatch or (lambda r, p: asyncio.sleep(0)), "p", "N")
        return pipe, route

    def test_dispatch_counted_and_clocked(self):
        pipe, route = self._pipe()
        self.run_async(pipe.handle_message(FakeMsg(b'{"data": 1}', seq=7), route))
        s = pipe.stats_snapshot()["st"]
        self.assertEqual((s["attempted"], s["dispatched"]), (1, 1))
        self.assertGreater(s["last_attempt_ts"], 0)
        self.assertGreaterEqual(s["last_dispatch_ts"], s["last_attempt_ts"] - 5)

    def test_shed_and_duplicate_counted_separately(self):
        pipe, route = self._pipe(rate=1)
        self.run_async(pipe.handle_message(FakeMsg(b'{"a":1}', seq=1), route))
        for i in range(3):
            self.run_async(pipe.handle_message(FakeMsg(b'{"b":%d}' % i, seq=10 + i), route))
        s = pipe.stats_snapshot()["st"]
        self.assertEqual(s["attempted"], 4)
        self.assertEqual(s["dispatched"], 1)
        self.assertEqual(s["shed"], 3)

    def test_dispatch_failure_counted_as_failed_and_still_raises(self):
        async def boom(route, prompt):
            raise RuntimeError("dispatch down")
        pipe, route = self._pipe(dispatch=boom)
        with self.assertRaises(RuntimeError):
            self.run_async(pipe.handle_message(FakeMsg(b'{"x":1}', seq=2), route))
        s = pipe.stats_snapshot()["st"]
        self.assertEqual(s["failed"], 1)
        self.assertEqual(s["dispatched"], 0)
        self.assertGreater(s["last_attempt_ts"], 0)

    def test_idle_route_has_no_stats_not_fake_zero_row(self):
        pipe, _route = self._pipe()
        self.assertEqual(pipe.stats_snapshot(), {})  # nothing attempted = no row, not a lie


class FetchResumeCursor(unittest.TestCase):
    """hjs-9um: per-call ephemeral consumers replayed the subject from stream start,
    so a second fetch re-read acked messages. The fix is an in-process resume cursor;
    this pins the cursor config without touching NATS (behavior probed live too)."""

    def _tools(self):
        from hermes_jetstream.tools import JetstreamTools
        from hermes_jetstream.config import Settings
        return JetstreamTools(Settings(subscribe_allowed=["ci.>"]), None)

    def test_no_cursor_means_no_config_override(self):
        self.assertIsNone(self._tools()._resume_cfg("ci.x"))

    def test_cursor_produces_start_sequence_plus_one(self):
        t = self._tools()
        t._advance_cursor("ci.x", [FakeMsg(b"a", seq=41), FakeMsg(b"b", seq=42)])
        cfg = t._resume_cfg("ci.x")
        self.assertIsNotNone(cfg)
        self.assertEqual(str(cfg.deliver_policy), "DeliverPolicy.BY_START_SEQUENCE")
        self.assertEqual(cfg.opt_start_seq, 43)

    def test_cursor_only_advances(self):
        t = self._tools()
        t._advance_cursor("ci.x", [FakeMsg(b"a", seq=50)])
        t._advance_cursor("ci.x", [FakeMsg(b"b", seq=45)])   # out-of-order batch: no rewind
        self.assertEqual(t._fetch_cursor["ci.x"], 50)


class BusLoopCapture(unittest.TestCase):
    """hjs-c81 dogfood: nats-py stores no _loop on the client, so a property that
    reads _nc._loop is ALWAYS None — which silently killed the lifecycle tap and
    forced tools onto the ephemeral path. bus.loop must be the loop that ran connect()."""

    def run_async(self, coro):
        return asyncio.run(coro)

    class _FakeNC:
        def __init__(self): self.is_closed = False
        async def connect(self, *a, **k): pass
        def jetstream(self): return object()
        async def close(self, **k): self.is_closed = True

    class _FakeNats:
        def NATS(self): return BusLoopCapture._FakeNC()

    def test_loop_is_connect_loop_not_none(self):
        from hermes_jetstream import bus as bus_mod
        from hermes_jetstream.bus import NatsBus
        from hermes_jetstream.config import Settings
        saved = bus_mod.nats
        bus_mod.nats = self._FakeNats()
        try:
            async def t():
                b = NatsBus(Settings(servers=["nats://x"], stream="s"), "p")
                await b.connect()
                import asyncio as a
                self.assertIs(b.loop, a.get_running_loop())   # the old getattr path: None
                await b.stop()
                self.assertIsNone(b.loop)
            self.run_async(t())
        finally:
            bus_mod.nats = saved


class WatchRegistryLogic(unittest.TestCase):
    def _reg(self, allowed=("ci.>",), max_watches=3, inject_ok=True):
        from hermes_jetstream.watch import WatchRegistry
        subs = []
        injects = []

        async def open_sub(subject, cb):
            subs.append(subject)
            return types.SimpleNamespace(cb=cb, unsubscribed=False)

        async def close_sub(sub):
            sub.unsubscribed = True

        async def inject(sid, text):  # async fake mirrors production async inject
            injects.append((sid, text))
            return inject_ok
        reg = WatchRegistry(policy=SubjectPolicy(list(allowed)), open_sub=open_sub,
                            close_sub=close_sub, inject=inject, max_watches=max_watches)
        return reg, subs, injects

    def test_allowlist_enforced_at_creation(self):
        reg, _, _ = self._reg()
        self.assertIn("ERROR", asyncio.run(reg.add("secret.thing", "s1")))
        self.assertIn("ERROR", asyncio.run(reg.add("", "s1")))
        self.assertIn("ERROR", asyncio.run(reg.add("ci.x", "")))  # no session context

    def test_watch_fire_injects_and_max_msgs_expires(self):
        reg, subs, injects = self._reg()
        out = asyncio.run(reg.add("ci.result.*", "sess-1", note="deploy gate", ttl_s=60, max_msgs=1))
        self.assertIn("Watching", out)
        w = reg._watches["w1"]
        msg = types.SimpleNamespace(subject="ci.result.red",
                                    data=json.dumps({"kind": "ci", "data": {"job": "r1"}}).encode())
        asyncio.run(w.sub.cb(msg))
        self.assertEqual(injects[0][0], "sess-1")
        self.assertIn("ci.result.red", injects[0][1])
        self.assertIn("deploy gate", injects[0][1])
        self.assertTrue(w.expired)          # max_msgs hit
        asyncio.run(reg.sweep())
        self.assertEqual(reg.count(), 0)    # swept away

    def test_inject_refused_closes_watch(self):
        reg, subs, _ = self._reg(inject_ok=False)
        asyncio.run(reg.add("ci.x", "s1"))
        msg = types.SimpleNamespace(subject="ci.x", data=b"{}")
        asyncio.run(reg._watches["w1"].sub.cb(msg))
        self.assertEqual(reg.count(), 0)      # refused inject -> watch removed

    def test_ttl_expiry_sweep_and_cap(self):
        reg, subs, _ = self._reg(max_watches=1)
        asyncio.run(reg.add("ci.a", "s1", ttl_s=0.01))
        time.sleep(0.02)
        asyncio.run(reg.sweep())
        self.assertEqual(reg.count(), 0)
        self.assertEqual(len(subs), 1)      # sub opened
        asyncio.run(reg.add("ci.a", "s1"))
        self.assertIn("limit", asyncio.run(reg.add("ci.b", "s2")))

    def test_unwatch_closes_sub(self):
        reg, subs, _ = self._reg()
        asyncio.run(reg.add("ci.x", "s1"))
        self.assertIn("Unwatched", asyncio.run(reg.remove("w1")))
        self.assertIn("ERROR", asyncio.run(reg.remove("w1")))


    def test_ensure_stream_never_creates(self):
        """Generality law: the plugin owns NO stream provisioning. No plugin module may
        call add_stream/delete_stream — only the drills (self-cleaning) do."""
        pkg = Path(__file__).resolve().parents[1] / "plugin" / "hermes_jetstream"
        for f in pkg.glob("*.py"):
            self.assertNotIn("add_stream", f.read_text(), f"{f.name} must not create streams")
            self.assertNotIn("delete_stream", f.read_text(), f"{f.name} must not delete streams")
            self.assertNotIn("update_stream", f.read_text(), f"{f.name} must not mutate streams")


class ConfigAudit(unittest.TestCase):
    def test_manifest_defaults_carry_no_secrets(self):
        """The credential law, made real: auth/tls default to empty containers and no
        baked string default is secret-shaped (the old line-regex never matched a line)."""
        import re
        from hermes_jetstream.envelope import find_secret_like
        text = (Path(__file__).resolve().parents[1] / "plugin" / "hermes_jetstream" /
                "plugin.yaml").read_text()
        for key in ("auth", "tls"):
            self.assertRegex(text, rf"(?m)^\s*{key}:.*default:\s*\{{\}}\s*\}}\s*$",
                             f"config_schema {key} must default to an empty dict")
        string_defaults = re.findall(r'default:\s*"([^"]*)"', text)
        self.assertIsNone(find_secret_like(string_defaults),
                          "config_schema carries a secret-shaped default")


class LifecycleTapPrivacy(unittest.TestCase):
    def test_whitelist_projection(self):
        out = pick_fields("session.start", {"platform": "tg", "session_key": "k",
                                            "message": "SECRET BODY", "extra": 1})
        self.assertEqual(out, {"platform": "tg", "session_key": "k"})

    def test_unknown_kind_projects_empty(self):
        self.assertEqual(pick_fields("nope", {"a": 1}), {})

    def test_tap_kinds_project_no_bodies(self):
        for kind, (_hook, fields) in _TAPS.items():
            forbidden = {"message", "prompt", "text", "args", "command", "payload_raw", "response"}
            self.assertFalse(forbidden & set(fields), f"{kind} whitelist leaks bodies")


class Config(unittest.TestCase):
    def test_env_expansion(self):
        os.environ["HJS_TEST_TOKEN"] = "s3cr3t"
        s = Settings(servers=["h:4222"])
        merged = s.merge_platform_config(s, type("PC", (), {"extra": {"token": "${HJS_TEST_TOKEN}"}, "token": None})())
        self.assertEqual(merged.token, "s3cr3t")

    def test_secret_expansion_prefers_agent_scope(self):
        # catalog rule 11: when agent.secret_scope is importable, ${VAR} goes
        # through get_secret (profile-scoped), never bare os.environ.
        import hermes_jetstream.config as cfg
        calls = []
        fake = types.ModuleType("agent.secret_scope")
        fake.get_secret = lambda name, default=None: (calls.append(name), "scoped")[1]
        fake_pkg = types.ModuleType("agent")
        fake_pkg.secret_scope = fake
        saved = {m: sys.modules.get(m) for m in ("agent", "agent.secret_scope")}
        sys.modules["agent"], sys.modules["agent.secret_scope"] = fake_pkg, fake
        try:
            os.environ["HJS_TEST_TOKEN"] = "environ-value"
            self.assertEqual(cfg._expand("${HJS_TEST_TOKEN}"), "scoped")
            self.assertEqual(calls, ["HJS_TEST_TOKEN"])
        finally:
            for m, v in saved.items():
                if v is None:
                    del sys.modules[m]
                else:
                    sys.modules[m] = v

    def test_auth_kwargs_precedence(self):
        import tempfile
        from pathlib import Path
        d = tempfile.mkdtemp()
        jwt_file = Path(d) / "u.creds"
        jwt_file.write_text("-----BEGIN NATS USER JWT-----\neyJhbGciOiJlZDI1NTE5In0\n------END NATS USER JWT------\n")
        seed_file = Path(d) / "seed.creds"
        seed_file.write_text("-----BEGIN USER NKEY SEED-----\nSUAAA\n------END USER NKEY SEED------\n")
        s = Settings(token="t", creds=str(jwt_file))
        self.assertEqual(s.auth_kwargs(), {"token": "t"})
        s2 = Settings(creds=str(jwt_file))
        self.assertEqual(s2.auth_kwargs(), {"user_credentials": str(jwt_file)})
        # seed-only file must NOT route to user_credentials (nats-py JWT reader hangs)
        s2b = Settings(creds=str(seed_file))
        self.assertEqual(s2b.auth_kwargs(), {"nkeys_seed_str": "SUAAA"})
        s3 = Settings(user="u", password="p")
        self.assertEqual(s3.auth_kwargs(), {"user": "u", "password": "p"})
        s4 = Settings(nkey="SUxxxx")
        self.assertEqual(s4.auth_kwargs(), {"nkeys_seed_str": "SUxxxx"})

    def test_wake_route_defaults(self):
        r = WakeRoute.from_dict({"name": "a", "subject": "x.y"})
        self.assertEqual(r.durable, "jetstream-a")
        with self.assertRaises(ValueError):
            WakeRoute.from_dict({"subject": "x.y"})
        # wildcard subject -> wildcard default durable must fail at config load
        with self.assertRaises(ValueError):
            WakeRoute.from_dict({"name": "ci.*", "subject": "ci.*"})
        with self.assertRaises(ValueError):
            WakeRoute.from_dict({"name": "a", "subject": "x.y", "durable": "bad durable"})
        self.assertEqual(
            WakeRoute.from_dict({"name": "a", "subject": "x.y", "durable": "mine"}).durable,
            "mine")


class ToolsPublishFetch(unittest.TestCase):
    """JetstreamTools surface without a live bus: every refusal path is a string,
    the bus is never reached (patched to explode if it were)."""

    def _tools(self, publish_allowed=("ci.emit", "ops.>"), subscribe_allowed=("ci.>",),
               max_payload_bytes=4096):
        from hermes_jetstream.tools import JetstreamTools
        s = Settings(servers=["h:1"], publish_allowed=list(publish_allowed),
                     subscribe_allowed=list(subscribe_allowed),
                     max_payload_bytes=max_payload_bytes)
        t = JetstreamTools(s, ctx=None)

        async def explode(*a, **k):
            raise AssertionError("bus must not be reached on a refused publish")
        t._publish = explode
        t._fetch = explode
        return t

    def run_async(self, coro):
        return asyncio.run(coro)

    def test_wildcard_publish_refused(self):
        t = self._tools()
        self.assertIn("literal", self.run_async(t.nats_publish("ops.>", {}, kind="k")))

    def test_allowlist_refused(self):
        t = self._tools()
        out = self.run_async(t.nats_publish("other.thing", {}, kind="k"))
        self.assertIn("publish_allowed", out)

    def test_empty_allowlist_denies_everything(self):
        t = self._tools(publish_allowed=())
        self.assertIn("ERROR", self.run_async(t.nats_publish("ci.emit", {}, kind="k")))

    def test_secret_shaped_payload_refused(self):
        t = self._tools()
        out = self.run_async(t.nats_publish("ci.emit", {"key": "sk-" + "A" * 20}, kind="k"))
        self.assertIn("secret", out)

    def test_oversize_envelope_refused(self):
        t = self._tools(max_payload_bytes=100)
        out = self.run_async(t.nats_publish("ci.emit", {"big": "x" * 500}, kind="k"))
        self.assertIn("max_payload_bytes", out)

    def test_publish_success_reports_ack(self):
        t = self._tools()
        async def fake_publish(subject, body):
            t.sent = (subject, body)
            return types.SimpleNamespace(stream="hermes", seq=7, duplicate=False)
        t._publish = fake_publish
        out = self.run_async(t.nats_publish("ci.emit", {"ok": True}, kind="ci-result"))
        self.assertIn("seq=7", out)
        subject, body = t.sent
        self.assertEqual(subject, "ci.emit")
        env = json.loads(body)
        self.assertEqual(env["kind"], "ci-result")
        self.assertEqual(env["data"], {"ok": True})
        self.assertEqual(env["schema"], "hermes-jetstream.v1")

    def test_duplicate_ack_reported(self):
        t = self._tools()
        async def dup(subject, body):
            return types.SimpleNamespace(stream="s", seq=1, duplicate=True)
        t._publish = dup
        self.assertIn("duplicate", self.run_async(t.nats_publish("ci.emit", {}, kind="k")))

    def test_fetch_respects_allowlist_and_clamps(self):
        t = self._tools()
        self.assertIn("subscribe_allowed", self.run_async(t.nats_fetch("secret.thing")))
        seen = {}
        async def fake_fetch(subject, timeout, batch):
            seen.update(timeout=timeout, batch=batch)
            return []
        t._fetch = fake_fetch
        out = self.run_async(t.nats_fetch("ci.x", timeout_seconds=9999, batch=99))
        self.assertIn("No messages", out)
        self.assertEqual((seen["timeout"], seen["batch"]), (300.0, 10))  # clamped

    def test_fetch_json_and_raw_bodies(self):
        t = self._tools()
        async def fake_fetch(subject, timeout, batch):
            return [FakeMsg(b'{"a": 1}'), FakeMsg(b"plain")]
        t._fetch = fake_fetch
        out = json.loads(self.run_async(t.nats_fetch("ci.x")))
        self.assertEqual(out, [{"a": 1}, "plain"])

    def test_msg_id_is_deterministic(self):
        from hermes_jetstream.tools import _msg_id
        self.assertEqual(_msg_id("ci.x", b"abc"), _msg_id("ci.x", b"abc"))
        self.assertNotEqual(_msg_id("ci.x", b"abc"), _msg_id("ci.x", b"abd"))
        self.assertTrue(_msg_id("ci.x", b"abc").startswith("hermes-"))

    def test_msg_id_salted_by_subject(self):
        """Same body on two subjects of one stream must NOT share a wire msg-id
        (JetStream dedupes Nats-Msg-Id per stream, hjs-cxe)."""
        sent = []
        t = self._tools(publish_allowed=("ops.>",))
        async def fake_ephemeral(fn):
            class FakeJS:
                async def publish(self, subject, body, timeout=None, headers=None):
                    sent.append((subject, (headers or {})["Nats-Msg-Id"]))
            return await fn(FakeJS())
        t._ephemeral = fake_ephemeral
        del t._publish  # un-stub: this test exercises the real _publish wire headers
        body = b'{"kind":"event","data":{}}'
        self.run_async(t._publish("ops.alpha", body))
        self.run_async(t._publish("ops.beta", body))
        self.assertEqual([s for s, _ in sent], ["ops.alpha", "ops.beta"])
        self.assertNotEqual(sent[0][1], sent[1][1])  # no cross-subject dedupe collision
        self.run_async(t._publish("ops.alpha", body))
        self.assertEqual(sent[2][1], sent[0][1])     # in-subject republish keeps id (dedupes)


class SettingsFromCtx(unittest.TestCase):
    """The ctx.get_config surface: from_plugin_ctx must expand ${VAR}, coerce lists,
    and fail closed on junk routes."""

    class _Ctx:
        def __init__(self, d):
            self._d = d
        def get_config(self, key, default=None):
            return self._d.get(key, default)

    def test_full_roundtrip_with_env_expansion(self):
        os.environ["HJS_T2_TOKEN"] = "tok-1"
        s = Settings.from_plugin_ctx(self._Ctx({
            "servers": [" h1:4222 ", "h2:4222", ""],
            "auth": {"token": "${HJS_T2_TOKEN}"},
            "publish_allowed": ["ci.emit "],
            "subscribe_allowed": "ci.>",          # single string coerced to list
            "wake": [{"name": "w", "subject": "ci.result"}, "junk"],
        }))
        self.assertEqual(s.token, "tok-1")
        self.assertEqual(s.servers, ["h1:4222", "h2:4222"])   # trimmed, empties dropped
        self.assertEqual(s.publish_allowed, ["ci.emit"])
        self.assertEqual(s.subscribe_allowed, ["ci.>"])
        self.assertEqual([r.name for r in s.wake], ["w"])      # junk entries dropped

    def test_missing_env_var_expands_empty(self):
        os.environ.pop("HJS_T2_ABSENT", None)
        s = Settings.from_plugin_ctx(self._Ctx({"auth": {"token": "${HJS_T2_ABSENT}"}}))
        self.assertEqual(s.token, "")

    def test_tls_kwargs(self):
        s = Settings()
        self.assertEqual(s.tls_kwargs(), {})                    # disabled -> nothing
        import tempfile
        d = tempfile.mkdtemp()
        s2 = Settings(tls_enabled=True)
        self.assertIn("tls", s2.tls_kwargs())                   # bare TLS: default ctx
        s2b = Settings(tls_enabled=True, tls_insecure_skip_verify=True)
        import ssl
        self.assertIs(s2b.tls_kwargs()["tls"].verify_mode, ssl.CERT_NONE)
        s3 = Settings(tls_enabled=True, tls_cert=str(Path(d) / "nope.pem"),
                      tls_key=str(Path(d) / "nope-key.pem"))
        with self.assertRaises(OSError):                        # unreadable mTLS pair fails loud
            s3.tls_kwargs()

    def test_creds_file_unreadable_raises_valueerror(self):
        s = Settings(creds=str(Path(tempfile.mkdtemp()) / "missing.creds"))
        with self.assertRaises(ValueError):
            s.auth_kwargs()


class HookRegistration(unittest.TestCase):
    """register_hooks fail-closed gates: no config = no wire; unknown kinds ignored;
    every enabled kind registers its mapped hook."""

    class _Ctx:
        def __init__(self):
            self.hooks, self.unloads = [], []
        def register_hook(self, name, fn):
            self.hooks.append(name)
        def on_unload(self, fn):
            self.unloads.append(fn)

    def test_disabled_noops(self):
        from hermes_jetstream.hooks import register_hooks
        ctx = self._Ctx()
        register_hooks(ctx, Settings(lifecycle_emit=[]), "p", lambda: None)
        self.assertEqual(ctx.hooks, [])

    def test_unknown_kind_ignored_known_wired(self):
        from hermes_jetstream.hooks import register_hooks
        ctx = self._Ctx()
        s = Settings(lifecycle_emit=["session.start", "does.not.exist"])
        register_hooks(ctx, s, "p", lambda: None)
        self.assertEqual(ctx.hooks, ["on_session_start"])
        self.assertEqual(len(ctx.unloads), 1)
        ctx.unloads[0]()  # stop must be safe to call

    def test_tap_projects_before_queueing(self):
        """A hook callback must never queue bodies: only whitelisted fields ride."""
        from hermes_jetstream.hooks import LifecycleTap
        tap = LifecycleTap(Settings(lifecycle_emit=["session.start"]), "p", lambda: None)
        tap._emit("session.start")(platform="tg", session_key="k", message="SECRET")
        subject, body = tap.q.get_nowait()
        self.assertEqual(subject, "hermes.session.start")
        self.assertNotIn("SECRET", body.decode())
        self.assertIn('"session_key"', body.decode())
        tap.stop()


if __name__ == "__main__":
    unittest.main(verbosity=2)


class LostWakeAccounting(unittest.TestCase):
    """hjs-25g + hjs-xq5: a lost wake must be RECORDED wherever it dies."""

    def _pipe(self, db, dispatch=None):
        return WakePipeline(["ci.>"], WakeLedger(db, reclaim_after_s=10),
                            dispatch or (lambda r, p: asyncio.sleep(0)), "p", "N")

    def test_startup_reconcile_marks_and_counts(self):
        db = Path(tempfile.mkdtemp()) / "l.db"
        led = WakeLedger(db, reclaim_after_s=10)
        led.claim("s:c:9", "r1", now=time.time() - 30)   # dead: past reclaim window
        led.claim("s:c:10", "r1", now=time.time())       # fresh: in flight elsewhere
        rows = led.reconcile_lost()
        self.assertEqual([r[0] for r in rows], ["s:c:9"])
        pipe = self._pipe(db)
        pipe.note_lost("r1", n=len(rows))
        self.assertEqual(pipe.stats_snapshot()["r1"]["lost"], 1)
        self.assertEqual(pipe.stats_snapshot()["r1"]["attempted"], 0)  # not a delivery attempt
        self.assertEqual(led.reconcile_lost(), [])       # recorded once; idempotent
        self.assertTrue(led.claim("s:c:9", "r1"))        # lost row re-claims: second chance

    def test_final_delivery_failure_records_loss(self):
        db = Path(tempfile.mkdtemp()) / "l.db"
        pipe = self._pipe(db, dispatch=lambda r, p: _boom())
        m = FakeMsg(b'{"data": 1}', seq=77, attempt=5)   # max_deliver=5: final delivery
        with self.assertRaises(RuntimeError):
            asyncio.run(pipe.handle_message(m, WakeRoute(name="r1", subject="ci.result")))
        st = pipe.stats_snapshot()["r1"]
        self.assertEqual(st["lost"], 1)
        self.assertTrue(m.terminaled)                    # consumer closes it terminal
        import sqlite3
        with sqlite3.connect(db) as c:
            status = c.execute("SELECT status FROM wake_claims WHERE dedupe_key LIKE '%:77'").fetchone()[0]
        self.assertEqual(status, "lost")

    def test_penultimate_failure_still_redelivers(self):
        db = Path(tempfile.mkdtemp()) / "l.db"
        pipe = self._pipe(db, dispatch=lambda r, p: _boom())
        m = FakeMsg(b'{"data": 1}', seq=78, attempt=4)   # one left: NOT the final delivery
        with self.assertRaises(RuntimeError):
            asyncio.run(pipe.handle_message(m, WakeRoute(name="r1", subject="ci.result")))
        self.assertEqual(pipe.stats_snapshot()["r1"]["lost"], 0)
        self.assertFalse(m.terminaled)


def _boom():
    raise RuntimeError("dispatch failed")


class ReconnectLogging(unittest.TestCase):
    """hjs-2qk: NatsBus logs the gap and counts reconnections."""

    def test_disconnect_reconnect_cycle(self):
        from hermes_jetstream.bus import NatsBus
        bus = NatsBus(Settings(), "t")
        with self.assertLogs("hermes_jetstream.bus", level="INFO") as logs:
            asyncio.run(bus._on_disconnected())
            asyncio.run(bus._on_reconnected())
        self.assertEqual(bus.reconnect_count, 1)
        self.assertTrue(any("disconnected" in m and m.startswith("WARNING") for m in logs.output))
        self.assertTrue(any("reconnected" in m and "reconnect_count=1" in m
                            and m.startswith("INFO") for m in logs.output))

    def test_intentional_close_is_quiet(self):
        import logging
        from hermes_jetstream.bus import NatsBus
        bus = NatsBus(Settings(), "t")
        bus._closing = True
        records = []

        class _H(logging.Handler):
            def emit(self, record):
                records.append(record)

        lg = logging.getLogger("hermes_jetstream.bus")
        h = _H()
        lg.addHandler(h)
        try:
            asyncio.run(bus._on_disconnected())
        finally:
            lg.removeHandler(h)
        self.assertEqual([r for r in records if "disconnected" in r.getMessage()], [])
        self.assertEqual(bus.reconnect_count, 0)


class ReconnectSupervisor(unittest.TestCase):
    """hjs-rb1: the bus supervisor takes over when nats-py's own reconnect
    machinery dies. The 2026-12-03 estate incident (est-vzqhn): 17 ECONNREFUSED
    retries, then the retry stream stopped forever mid-outage — nats-py's
    _attempt_reconnect let a non-listed exception escape its task and the
    exception was never retrieved, so nothing retried and nothing logged.
    Council-reviewed (F1-F5): superseded-client closes must not re-stamp the
    outage, retires during a rebuild window must win, zombies rebuild (nats-py
    force_reconnect is a silent no-op there), backoff is for surfacing errors."""

    class _Sub:
        def __init__(self, name):
            self.name = name
            self.drained = False

        async def drain(self):
            self.drained = True

        async def unsubscribe(self):
            self.drained = True

    class _Task:
        """Stand-in for asyncio.Task's done()/exception() surface."""
        def __init__(self, done=False, exc=None):
            self._done, self._exc = done, exc

        def done(self):
            return self._done

        def exception(self):
            return self._exc

    class _NC:
        """Fake nats-py client. close() mimics the real one: nats-py's _close
        fires disconnected_cb UNCONDITIONALLY (council F1)."""
        def __init__(self, bus=None, *, connected=False, closed=False,
                     reconnecting=False, task=None):
            self.bus = bus
            self.is_connected, self.is_closed = connected, closed
            self.is_reconnecting = reconnecting
            self._reconnection_task = task

        async def close(self):
            self.is_closed = True
            if self.bus is not None:
                await self.bus._on_disconnected()

        def jetstream(self):
            return object()

    class _FakeNatsMod:
        class NATS:
            async def connect(self, *a, **kw):
                pass

            async def close(self):
                pass

            def jetstream(self):
                return ReconnectSupervisor._NC(connected=True)

    @staticmethod
    def _bus(**over):
        s = Settings()
        for k, v in over.items():
            setattr(s, k, v)
        from hermes_jetstream.bus import NatsBus
        return NatsBus(s, "t")

    def _stub_rebind(self, bus):
        """Patch nats + subscribe_wake so _rebuild completes hermetically;
        returns (rebound_list, restore_fn)."""
        import hermes_jetstream.bus as busmod
        rebound = []
        real = busmod.nats

        async def fake_sub_wake(subject, queue, on_message):
            rebound.append(queue)
            sub = ReconnectSupervisor._Sub(queue)
            bus._subs.append(sub)
            bus._sub_by_queue[queue] = sub
            return sub

        bus.subscribe_wake = fake_sub_wake
        busmod.nats = self._FakeNatsMod

        def restore():
            busmod.nats = real
        return rebound, restore

    def test_alive_task_is_left_alone(self):
        bus = self._bus()
        nc = self._NC(task=self._Task(done=False))
        bus._nc = nc
        asyncio.run(bus._supervise_tick())
        self.assertFalse(nc.is_closed)  # no rebuild happened

    def test_zombie_rebuilds_not_nudged(self):
        # council F4: nats-py 2.16 force_reconnect() early-returns silently when
        # not connected — the nudge branch can only spin; zombie must rebuild.
        bus = self._bus()
        nc = self._NC(bus, task=None, reconnecting=False)
        bus._nc = nc
        rebound, restore = self._stub_rebind(bus)
        try:
            with self.assertLogs("hermes_jetstream.bus", level="INFO") as logs:
                asyncio.run(bus._supervise_tick())
        finally:
            restore()
        self.assertTrue(any("zombie" in m for m in logs.output), logs.output)
        self.assertTrue(any("supervisor rebuilt" in m for m in logs.output))
        self.assertTrue(nc.is_closed)  # superseded client cleaned up
        self.assertEqual(bus.reconnect_count, 1)

    def test_reconnecting_microwindow_no_action(self):
        # is_reconnecting but the task handle has not been set yet: wait a tick.
        bus = self._bus()
        nc = self._NC(bus, task=None, reconnecting=True)
        bus._nc = nc
        asyncio.run(bus._supervise_tick())
        self.assertFalse(nc.is_closed)

    def test_dead_task_is_logged_and_rebuilds(self):
        bus = self._bus()
        nc = self._NC(bus, task=self._Task(done=True, exc=RuntimeError("boom")))
        bus._nc = nc
        bus._wake_specs["q1"] = {"subject": "a.b", "queue": "q1",
                                 "on_message": lambda msg: None}
        rebound, restore = self._stub_rebind(bus)
        try:
            with self.assertLogs("hermes_jetstream.bus", level="INFO") as logs:
                asyncio.run(bus._supervise_tick())
        finally:
            restore()
        self.assertTrue(any("reconnect task died" in m and "boom" in m
                            for m in logs.output), logs.output)
        self.assertEqual(rebound, ["q1"])          # wake consumer re-bound
        self.assertEqual(bus.reconnect_count, 1)   # counted as a reconnection
        self.assertTrue(nc.is_closed)              # superseded client closed

    def test_rebuild_close_does_not_restamp_outage(self):
        # council F1: nats-py _close fires disconnected_cb unconditionally;
        # the deliberate close of the superseded client must NOT re-stamp
        # retrying_since on a healthy rebuilt bus nor log a bogus disconnected.
        bus = self._bus()
        nc = self._NC(bus, task=self._Task(done=True, exc=RuntimeError("boom")))
        bus._nc = nc
        rebound, restore = self._stub_rebind(bus)
        try:
            with self.assertLogs("hermes_jetstream.bus", level="INFO"):
                asyncio.run(bus._supervise_tick())
        finally:
            restore()
        self.assertIsNone(bus.retrying_since())

    def test_retire_during_subscribe_does_not_resurrect(self):
        # council F2: a deregister landing while a rebind subscribe is in
        # flight must win — the fresh sub is drained, the dead spec stays dead.
        import hermes_jetstream.bus as busmod
        from nats.js.errors import NotFoundError
        bus = self._bus()
        started = asyncio.Event()

        class _JS:
            async def consumer_info(self, stream, durable):
                raise NotFoundError()

            async def subscribe(self, subject, **kw):
                started.set()
                await asyncio.sleep(0.01)  # the race window
                return ReconnectSupervisor._Sub("q1")

        bus._js = _JS()
        bus._wake_specs["q1"] = {"subject": "a.b", "queue": "q1",
                                 "on_message": lambda msg: None}

        async def scenario():
            task = asyncio.ensure_future(bus.subscribe_wake(
                subject="a.b", queue="q1", on_message=lambda msg: None))
            await started.wait()
            await bus.retire_wake("q1")
            return await task

        sub = asyncio.run(scenario())
        self.assertTrue(sub.drained)
        self.assertEqual(bus._wake_specs, {})   # NOT resurrected
        self.assertEqual(bus._subs, [])

    def test_rebuild_backoff_grows_and_caps(self):
        bus = self._bus(reconnect_wait_s=1, reconnect_max_wait_s=4)
        slept = []
        attempts = {"n": 0}
        import hermes_jetstream.bus as busmod

        class _FlakyNats:
            class NATS:
                async def connect(self, *a, **kw):
                    attempts["n"] += 1
                    if attempts["n"] <= 4:
                        raise ConnectionRefusedError("down")

                async def close(self):
                    pass

                def jetstream(self):
                    return object()

        real_nats, real_asyncio = busmod.nats, busmod.asyncio
        busmod.nats = _FlakyNats
        busmod.asyncio = types.SimpleNamespace(
            **{k: getattr(asyncio, k) for k in
               ("create_task", "CancelledError", "get_running_loop", "InvalidStateError")},
            sleep=lambda d: slept.append(d) or asyncio.sleep(0),
        )
        try:
            asyncio.run(bus._rebuild())
        finally:
            busmod.nats, busmod.asyncio = real_nats, real_asyncio
        self.assertEqual(attempts["n"], 5)
        self.assertEqual(slept, [1, 2, 4, 4])  # exponential, capped at reconnect_max_wait_s

    def test_retire_wake_survives_rebind(self):
        bus = self._bus()
        sub = self._Sub("q1")
        bus._wake_specs["q1"] = {"subject": "a.b", "queue": "q1",
                                 "on_message": lambda msg: None}
        bus._sub_by_queue["q1"] = sub
        bus._subs.append(sub)
        asyncio.run(bus.retire_wake("q1"))
        self.assertTrue(sub.drained)
        self.assertEqual(bus._wake_specs, {})
        self.assertEqual(bus._subs, [])
        asyncio.run(bus.retire_wake("q1"))  # idempotent

    def test_retrying_since_set_only_while_down(self):
        bus = self._bus()
        self.assertIsNone(bus.retrying_since())
        asyncio.run(bus._on_disconnected())
        rs = bus.retrying_since()
        self.assertIsNotNone(rs)
        self.assertTrue(rs.endswith("Z"))
        asyncio.run(bus._on_reconnected())
        self.assertIsNone(bus.retrying_since())

    def test_knobs_are_config_settable(self):
        class _Ctx:
            def get_config(self, key, default=None):
                return {"reconnect_wait_s": 3, "reconnect_max_wait_s": 60,
                        "ping_interval_s": 15,
                        "reconnect_attempts": 50}.get(key, default)

        s = Settings.from_plugin_ctx(_Ctx())
        self.assertEqual(s.reconnect_wait_s, 3)
        self.assertEqual(s.reconnect_max_wait_s, 60)
        self.assertEqual(s.ping_interval_s, 15)
        self.assertEqual(s.reconnect_attempts, 50)

    def test_platform_extra_overlay_clamps_knobs(self):
        # hjs-rb1 (council: overlay must not skip the floors): platforms
        # ._extra reconnect knobs apply with the same clamps as plugin settings.
        s = Settings()
        extra = {"reconnect_wait_s": 0, "reconnect_max_wait_s": 1,
                 "ping_interval_s": 15, "reconnect_attempts": 50,
                 "connect_timeout_s": "7.5"}
        pc = types.SimpleNamespace(extra=extra, token=None)
        s2 = Settings.merge_platform_config(s, pc)
        self.assertEqual(s2.reconnect_wait_s, 1)      # floored, no hot loop
        self.assertEqual(s2.reconnect_max_wait_s, 2)  # floored
        self.assertEqual(s2.ping_interval_s, 15)
        self.assertEqual(s2.reconnect_attempts, 50)
        self.assertEqual(s2.connect_timeout_s, 7.5)

    def test_keepalive_reaches_client_kwargs(self):
        from hermes_jetstream.bus import NatsBus
        bus = NatsBus(Settings(ping_interval_s=15, reconnect_wait_s=4), "t")
        kw = bus._client_kwargs()
        self.assertEqual(kw["ping_interval"], 15)
        self.assertEqual(kw["reconnect_time_wait"], 4)
        bus0 = NatsBus(Settings(ping_interval_s=0), "t")
        kw0 = bus0._client_kwargs()
        self.assertNotIn("ping_interval", kw0)  # 0 defers to the library


class LifecycleTapCounters(unittest.TestCase):
    """hjs-azz: the tap counts every emit decision; failures are loud."""

    def test_emit_and_publish_counted(self):
        from hermes_jetstream.hooks import LifecycleTap, tap_stats
        tap = LifecycleTap(Settings(lifecycle_emit=["session.start"]), "p", lambda: None)
        before = tap_stats()["emitted"]
        tap._emit("session.start")(platform="tg", session_key="k")
        self.assertEqual(tap.stats()["emitted"], 1)
        self.assertGreaterEqual(tap_stats()["emitted"], before + 1)
        tap.stop()

    def test_publish_failure_counted_and_loud(self):
        from hermes_jetstream.hooks import LifecycleTap
        tap = LifecycleTap(Settings(lifecycle_emit=["session.start"]), "p", lambda: None)
        tap._emit("session.start")(platform="tg", session_key="k")

        class _DeadBus:
            loop = None
        bus = _DeadBus()
        tap.get_bus = lambda: bus
        # loop None -> the drain skips publish: must count as failed, not silently drop
        # by injecting a get_bus that raises instead:
        def _boom_bus():
            raise RuntimeError("bus gone")
        tap.get_bus = _boom_bus
        tap._stop.clear()
        t = threading.Thread(target=tap._drain, daemon=True)
        t.start()
        time.sleep(1.5)
        tap._stop.set()
        t.join(timeout=3)
        self.assertGreaterEqual(tap.stats()["failed"], 1)

    def test_oversize_dropped_counted(self):
        from hermes_jetstream.hooks import LifecycleTap
        tap = LifecycleTap(Settings(lifecycle_emit=["session.start"], max_payload_bytes=10),
                           "p", lambda: None)
        tap._emit("session.start")(platform="tg", session_key="k" * 100)
        self.assertEqual(tap.stats()["dropped"], 1)
        tap.stop()


class MonorepoDiscovery(unittest.TestCase):
    """hjs-c03: a bare-repo install publishes the clone root; plugin.yaml sits two
    levels below it and is invisible under the core's discovery depth rule, so the
    platform dies as an unhelpful None. Simulates the core's own rule (one-level
    recursion into a manifest-less dir, depth-capped) against the repo's real files."""

    ROOT = Path(__file__).resolve().parents[1]

    def _scan(self, root, depth=0):  # mirrors hermes_cli.plugins_discovery.scan_directory
        found = []
        for child in sorted(root.iterdir()):
            if not child.is_dir() or child.name.startswith((".", "__")):
                continue
            manifest = child / "plugin.yaml"
            if manifest.exists():
                found.append(manifest)
            elif depth >= 1:
                continue  # core: "no plugin.yaml, depth cap reached"
            else:
                found.extend(self._scan(child, depth + 1))
        return found

    def _published(self, unit_path):  # install publishes <unit> as <plugins_dir>/hermes-jetstream
        td = tempfile.mkdtemp()
        os.symlink(str(unit_path), str(Path(td) / "hermes-jetstream"))
        return self._scan(Path(td))

    def test_bare_repo_publish_hides_manifest(self):
        self.assertEqual(self._published(self.ROOT), [])  # substance reproduced

    def test_unit_subdir_publish_is_discoverable(self):
        found = self._published(self.ROOT / "plugin" / "hermes_jetstream")
        self.assertEqual(len(found), 1)
        text = found[0].read_text()
        self.assertRegex(text, r"(?m)^name:\s*hermes-jetstream\s*$")
        self.assertIn("python_dependencies", text)

    def test_readme_install_command_resolves_to_manifest(self):
        import re
        m = re.search(r"hermes plugins install\s+(\S+)", (self.ROOT / "README.md").read_text())
        self.assertIsNotNone(m, "README must document an install command")
        ident = m.group(1).rstrip("/")
        parts = ident.split("/")
        if len(parts) >= 4:
            # git-identifier fallback form: resolves to this very manifest on disk
            self.assertTrue((self.ROOT.joinpath(*parts[2:]) / "plugin.yaml").is_file())
        else:
            # catalog-name form (primary install path): name must match the manifest
            self.assertEqual(ident, "hermes-jetstream",
                             "catalog install identifier must be the published plugin name")


class PlatformFailureNamesItsReason(unittest.TestCase):
    """hjs-c03: create_adapter returns None on missing deps and prints
    PlatformEntry.install_hint in that line — register() must fill it."""

    def test_register_advertises_install_hint(self):
        import hermes_jetstream
        captured = {}

        class Ctx:
            def get_config(self, key, default=None):
                return default
            def register_platform(self, **kw):
                captured.update(kw)
            def register_tool(self, **kw):
                pass
            def on_unload(self, fn):
                pass

        hermes_jetstream.register(Ctx())
        hint = captured.get("install_hint", "")
        self.assertIn("nats-py", hint)  # remedy 1: the dep itself
        self.assertIn("plugins install", hint)  # remedy 2: the unit-subdir identifier
        self.assertIsNotNone(captured.get("check_fn"))


class WakeBindExistingConsumer(unittest.TestCase):
    """hjs-246: nats-py >=2.16 subscribe_bind raises TypeError when a caller
    passes a config without deliver_subject for an EXISTING durable push
    consumer (the new-inbox branch runs only on first create). subscribe_wake
    must hand back the server's deliver_subject — a push consumer's subject is
    immutable, so the server's value is the only legal one."""

    def _stub_nats(self):
        import sys, types
        nats = types.ModuleType("nats")
        js_mod = types.ModuleType("nats.js")
        api = types.ModuleType("nats.js.api")
        errors = types.ModuleType("nats.js.errors")
        class ConsumerConfig:
            deliver_subject = None      # mirror the real dataclass default
            def __init__(self, **kw):
                self.__dict__.update(kw)
        class NotFoundError(Exception):
            pass
        api.ConsumerConfig = ConsumerConfig
        errors.NotFoundError = NotFoundError
        js_mod.api = api
        js_mod.errors = errors
        nats.js = js_mod
        saved = {k: sys.modules.get(k) for k in ("nats", "nats.js", "nats.js.api", "nats.js.errors")}
        sys.modules.update({"nats": nats, "nats.js": js_mod,
                            "nats.js.api": api, "nats.js.errors": errors})
        return ConsumerConfig, errors.NotFoundError, saved

    def _restore(self, saved):
        import sys
        for k, v in saved.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v

    def _bus(self):
        import types
        from hermes_jetstream.bus import NatsBus
        bus = NatsBus(types.SimpleNamespace(stream="hermes"), "test")
        return bus

    def test_existing_consumer_binds_with_server_subject(self):
        import asyncio, sys, types
        ConsumerConfig, NotFound, saved = self._stub_nats()
        try:
            bus = self._bus()
            seen = {}
            class FakeJS:
                async def consumer_info(self, stream, name):
                    return types.SimpleNamespace(
                        config=types.SimpleNamespace(deliver_subject="$JS.DS.INBOX.fixed"))
                async def subscribe(self, subject, **kw):
                    if getattr(kw["config"], "deliver_subject", None) is None:
                        raise TypeError("config.deliver_subject is required")
                    seen.update(kw)
                    return "sub-handle"
            bus._js = FakeJS()
            async def on_msg(msg):
                pass
            sub = asyncio.run(bus.subscribe_wake(subject="wake.x", queue="q1", on_message=on_msg))
            self.assertEqual(sub, "sub-handle")
            self.assertEqual(seen["config"].deliver_subject, "$JS.DS.INBOX.fixed")
            self.assertEqual(seen["durable"], "q1")
        finally:
            self._restore(saved)

    def test_missing_consumer_creates_without_subject(self):
        import asyncio, sys, types
        ConsumerConfig, NotFound, saved = self._stub_nats()
        try:
            bus = self._bus()
            seen = {}
            class FakeJS:
                async def consumer_info(self, stream, name):
                    raise NotFound("no consumer")
                async def subscribe(self, subject, **kw):
                    seen.update(kw)   # first-create: deliver_subject stays None, nats-py mints it
                    return "sub-handle"
            bus._js = FakeJS()
            async def on_msg(msg):
                pass
            sub = asyncio.run(bus.subscribe_wake(subject="wake.x", queue="q1", on_message=on_msg))
            self.assertEqual(sub, "sub-handle")
            self.assertIsNone(seen["config"].deliver_subject)
            self.assertEqual(seen["config"].max_deliver, 5)
        finally:
            self._restore(saved)


class ConsumerInventory(unittest.TestCase):
    """sys-zga2wb: jetstream_status.consumer_inventory rows come from per-durable
    consumer_info (consumer LIST rows carry no state). Push = deliver_subject set,
    pull = unset, NotFound = missing — the squat class status was blind to."""

    def _stub_nats(self):
        import sys, types
        nats = types.ModuleType("nats")
        js_mod = types.ModuleType("nats.js")
        api = types.ModuleType("nats.js.api")
        errors = types.ModuleType("nats.js.errors")
        class NotFoundError(Exception):
            pass
        errors.NotFoundError = NotFoundError
        nats.js = js_mod
        js_mod.errors = errors
        saved = {k: sys.modules.get(k) for k in ("nats", "nats.js", "nats.js.api", "nats.js.errors")}
        sys.modules.update({"nats": nats, "nats.js": js_mod, "nats.js.errors": errors})
        return errors.NotFoundError, saved

    def test_consumer_inventory_push_pull_missing(self):
        import asyncio, sys, types
        NotFound, saved = self._stub_nats()
        try:
            from hermes_jetstream.bus import NatsBus
            bus = NatsBus(types.SimpleNamespace(stream="hermes"), "test")
            class FakeJS:
                async def consumer_info(self, stream, name):
                    assert stream == "hermes"
                    if name == "jetstream-a":   # push: deliver_subject set
                        return types.SimpleNamespace(
                            config=types.SimpleNamespace(
                                deliver_subject="$JS.DS.INBOX.fixed"),
                            push_bound=True,
                            num_pending=3, num_ack_pending=1,
                            delivered=types.SimpleNamespace(
                                stream_seq=41, last_active="2026-11-05T00:00:00"))
                    if name == "jetstream-b":   # pull: no deliver_subject
                        return types.SimpleNamespace(
                            config=types.SimpleNamespace(deliver_subject=None),
                            num_pending=0, num_ack_pending=0)
                    raise NotFound("no consumer")   # squat/never-created durable
            bus._js = FakeJS()
            rows = asyncio.run(bus.consumer_inventory(
                ["jetstream-c", "jetstream-b", "jetstream-a"]))
            self.assertEqual([r["durable"] for r in rows],
                             ["jetstream-a", "jetstream-b", "jetstream-c"])  # sorted
            self.assertEqual(rows[0], {"durable": "jetstream-a", "mode": "push",
                                       "deliver_subject": "$JS.DS.INBOX.fixed",
                                       "push_bound": True,  # review: live-subscriber truth
                                       "num_pending": 3, "num_ack_pending": 1,
                                       # sys-ywcfn4: server-side proof-of-life rides along
                                       "delivered_stream_seq": 41,
                                       "delivered_last_active": "2026-11-05T00:00:00"})
            self.assertEqual(rows[1]["mode"], "pull")
            self.assertIsNone(rows[1]["deliver_subject"])
            self.assertIsNone(rows[1]["delivered_last_active"])  # absent field, not a fake 0
            self.assertEqual(rows[2], {"durable": "jetstream-c", "mode": "missing"})
        finally:
            for k, v in saved.items():
                if v is None:
                    sys.modules.pop(k, None)
                else:
                    sys.modules[k] = v


class StatusCliFallbackConsumerTruth(unittest.TestCase):
    """sys-ywcfn4: jetstream_status with no live adapter answers from the SERVER (a
    route is bound iff its push consumer is live — push_bound; existence is a separate
    fact: a dead gateway's durable and a pull squatter both exist yet are not bound).
    gateway_state.json mirrors
    the gateway's IN-PROCESS counters — zeroed by every restart — so a live route read
    as dead there; the file now earns an mtime and a stale-unverified label, nothing more.
    Stubbed JetStream manager (fake-bus pattern): NotFoundError is a verdict, not an error."""

    def test_status_cli_fallback_consumer_truth(self):
        import sys, types
        # nats stub: consumer_inventory catches exactly nats.js.errors.NotFoundError
        nats = types.ModuleType("nats")
        js_mod = types.ModuleType("nats.js")
        errors = types.ModuleType("nats.js.errors")
        class NotFoundError(Exception):
            pass
        errors.NotFoundError = NotFoundError
        nats.js = js_mod
        js_mod.errors = errors
        nats_js_api = types.ModuleType("nats.js.api")
        keys = ("nats", "nats.js", "nats.js.api", "nats.js.errors")
        saved = {k: sys.modules.get(k) for k in keys}
        sys.modules.update({"nats": nats, "nats.js": js_mod, "nats.js.api": nats_js_api,
                            "nats.js.errors": errors})
        # hermes_constants stub so the mirror hint points at a tmp home, not this box
        hc = types.ModuleType("hermes_constants")
        home = Path(tempfile.mkdtemp())
        (home / "gateway_state.json").write_text("{}")
        hc.get_hermes_home = lambda: home
        saved["hermes_constants"] = sys.modules.get("hermes_constants")
        sys.modules["hermes_constants"] = hc
        import hermes_jetstream.runtime_routes as rr
        saved_store = rr.default_store
        store = rr.RuntimeRouteStore(home / "wake-routes.json")
        store.put({"name": "rt-live", "subject": "wake.live"})
        store.put({"name": "rt-junk"})                     # junk row must be named, not vanish
        rr.default_store = lambda: store
        try:
            from hermes_jetstream.tools import JetstreamTools
            s = Settings(servers=["h:1"], stream="hermes", subscribe_allowed=["wake.>"],
                         wake=[WakeRoute.from_dict({"name": "hjs-peek", "subject": "wake.peek"}),
                               WakeRoute.from_dict({"name": "ghost", "subject": "wake.ghost"})])
            t = JetstreamTools(s, None)
            def fake_ephemeral(fn):                        # the seam _ephemeral uses for CLI calls
                async def _go(js):
                    return await fn(js)
                return _go(FakeJS())
            class FakeJS:
                async def consumer_info(self, stream, durable):
                    self.seen = getattr(self, "seen", []) + [durable]
                    if durable == "jetstream-hjs-peek":
                        return types.SimpleNamespace(
                            config=types.SimpleNamespace(
                                deliver_subject="$JS.DS.peek"),
                            push_bound=True,
                            num_pending=5, num_ack_pending=2,
                            delivered=types.SimpleNamespace(stream_seq=41,
                                                            last_active="2026-11-05T06:51:00"))
                    if durable == "jetstream-rt-live":
                        return types.SimpleNamespace(
                            config=types.SimpleNamespace(deliver_subject="$JS.DS.rt"),
                            push_bound=False,  # dead/restarting gateway: durable live, no subscriber
                            num_pending=0, num_ack_pending=0,
                            delivered=types.SimpleNamespace(stream_seq=9,
                                                            last_active="2026-11-04T22:00:00"))
                    raise NotFoundError(durable)           # ghost: never bound (or squatted)
            t._ephemeral = fake_ephemeral
            payload = json.loads(asyncio.run(t.status_cli_fallback()))
        finally:
            rr.default_store = saved_store
            for k, v in saved.items():
                if v is None:
                    sys.modules.pop(k, None)
                else:
                    sys.modules[k] = v

        rows = {r["route"]: r for r in payload["wake_routes"]}
        self.assertEqual(set(rows), {"hjs-peek", "ghost", "rt-live"})
        self.assertEqual(rows["hjs-peek"]["source"], "config")
        self.assertTrue(rows["hjs-peek"]["bound"])          # push + push_bound=True
        self.assertEqual(rows["hjs-peek"]["mode"], "push")
        self.assertTrue(rows["hjs-peek"]["exists"])
        self.assertEqual(rows["hjs-peek"]["num_pending"], 5)
        self.assertEqual(rows["hjs-peek"]["num_ack_pending"], 2)
        self.assertEqual(rows["hjs-peek"]["delivered_last_active"], "2026-11-05T06:51:00")
        self.assertEqual(rows["ghost"]["source"], "config")
        self.assertFalse(rows["ghost"]["bound"])           # NotFoundError -> not bound, not error
        self.assertFalse(rows["ghost"]["exists"])
        self.assertEqual(rows["ghost"]["mode"], "missing")
        self.assertEqual(rows["rt-live"]["source"], "runtime")
        self.assertTrue(rows["rt-live"]["exists"])         # durable is there...
        self.assertFalse(rows["rt-live"]["bound"])         # ...but push_bound=False: gateway dead, not alive
        self.assertEqual(payload["runtime_junk"], {"rt-junk": "wake route 'rt-junk' requires a subject"})
        mirror = payload["gateway_state_mirror"]
        self.assertIn("stale-unverified", mirror["verdict"])
        self.assertTrue(mirror["mtime"])                   # the date decides, not the counters
        self.assertNotIn("check gateway_state.json", json.dumps(payload))
class EventFireQueue(unittest.TestCase):
    """Queue, don't drop (hjs-wakeq): an event wake that lands while the job's lap is in
    flight must leave a durable re-fire intent, not `already_firing` silence. The cron
    layer's ``trigger_job`` (faked here) is the queue: its run-now marker pair in the job
    store is drained by the scheduler as one extra fire after the in-flight lap
    (cron/extra_fire — coalesced, crash-safe, restart-safe); that drain machinery is core
    behavior, not the unit under test here."""

    _LIVE_CLAIM = {"claimed": False, "success": False,
                   "error": "Job is already being fired by the scheduler; not run again."}

    def _deliver(self, result, calls, queue_ret=None, raises=None):
        from hermes_jetstream.adapter import deliver_event_fire

        def fire(job, ctx):
            return dict(result)

        def queue(job, ctx):
            calls.append((job, ctx))
            if raises:
                raise raises
            return queue_ret
        return deliver_event_fire("j1", "ctx", fire, queue)

    def test_live_claim_refusal_queues_durable_refire(self):
        calls = []
        verdict, _reason = self._deliver(self._LIVE_CLAIM, calls, queue_ret={"id": "j1"})
        self.assertEqual(verdict, "queued")
        self.assertEqual(calls, [("j1", "ctx")])  # the transient event context rides along

    def test_already_running_wording_also_queues(self):
        calls = []
        verdict, _reason = self._deliver(
            {"claimed": False, "success": False,
             "error": "Job is already running (a scheduler tick or another manual run is "
                      "executing it); not started again."},
            calls, queue_ret={"id": "j1"})
        self.assertEqual(verdict, "queued")
        self.assertEqual(len(calls), 1)

    def test_missing_or_paused_job_is_not_queued(self):
        # A stale event must never resurrect a gone or paused job (webhook parity).
        for err in ("Cron job 'gone' not found.",
                    "Job is paused/disabled; resume it before running."):
            calls = []
            verdict, reason = self._deliver(
                {"claimed": False, "success": False, "error": err}, calls)
            self.assertEqual(verdict, "incomplete")
            self.assertEqual(calls, [])
            self.assertIn(err, reason)

    def test_terminal_race_while_queueing_reports_gone(self):
        calls = []
        verdict, _reason = self._deliver(self._LIVE_CLAIM, calls,
                                         raises=ValueError("job is completed (terminal)"))
        self.assertEqual(verdict, "gone")
        self.assertEqual(len(calls), 1)

    def test_successful_fire_is_not_queued(self):
        calls = []
        verdict, _reason = self._deliver(
            {"claimed": True, "success": True, "error": None}, calls)
        self.assertEqual(verdict, "fired")
        self.assertEqual(calls, [])
