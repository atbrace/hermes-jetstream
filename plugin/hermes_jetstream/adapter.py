"""JetStream platform adapter: lifecycle host for the bus + wake consumers.

connect() (gateway startup / platform enable) opens the connection and one durable push
consumer per configured wake route; disconnect() drains them. Sends are a no-op: this
platform delivers events IN, replies flow through normal platform routes (raft precedent).
All gateway imports are lazy so the module loads (and unit tests import) without hermes.
"""
from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, Dict, Optional

from .bus import NatsBus, HAVE_NATS
from .config import Settings
from .envelope import GATEWAY_NONCE
from .ledger import WakeLedger
from .wake import WakePipeline
from .watch import WatchRegistry
from .runtime_routes import RuntimeRouteStore, STORE_FILENAME, tag_sources
from .subject import SubjectPolicy, matches_any

logger = logging.getLogger("hermes_jetstream.adapter")

_ACTIVE = set()
_ACTIVE_LOCK = __import__("threading").Lock()
_PLUGIN_CTX: list = []

# Refusal reasons from the cron layer (tools.cronjob_tools._claim_for_manual_run) that mean
# "a lap is in flight" — the one class of refusal an event wake must NOT discard. Matched as
# lowercase substrings so a re-worded core message degrades to the old loud-warning path
# instead of silently re-introducing the drop.
_LIVE_CLAIM_MARKS = ("already being fired", "already running")


def is_live_claim_refusal(result) -> bool:
    """True when an event fire was refused because the job's live ``fire_claim`` is held
    by an in-flight run (as opposed to the job being gone/paused/terminal — a stale event
    must never resurrect those)."""
    return (not result.get("claimed")
            and any(m in str(result.get("error") or "").lower() for m in _LIVE_CLAIM_MARKS))


def deliver_event_fire(job_ref: str, context: str, fire, queue):
    """Deliver one event fire with queue-not-drop semantics (hjs-wakeq; tested seam —
    ``fire``/``queue`` are the cron layer's ``execute_job_for_event`` / ``trigger_job``).

    Returns ``(verdict, reason)`` for logging. Live-claim refusal -> ``queue`` files the
    durable re-fire intent: trigger_job stamps the run-now marker pair (``manual_run_at``
    + ``next_run_at`` + the saved slot) into the job store, the scheduler drains it as ONE
    extra fire after the in-flight lap releases its claim, repeats during the lap coalesce
    into the one extra lap, and the intent survives a gateway restart. Gone/paused/terminal
    refusals stay loud warnings — queued unchanged — webhook parity preserved."""
    result = fire(job_ref, context)
    if result.get("success"):
        return "fired", ""
    error = str(result.get("error") or "")
    if is_live_claim_refusal(result):
        try:
            if queue(job_ref, context) is not None:
                return "queued", ""
        except ValueError:
            return "gone", error  # turned terminal between refusal and queue
        return "gone", error
    return "incomplete", error


def set_plugin_ctx(ctx) -> None:
    """Called from register(): the ctx owns the consent-gated inject_message rail."""
    _PLUGIN_CTX.clear()
    _PLUGIN_CTX.append(ctx)


def check_deps() -> bool:
    """PASSIVE probe (status displays call it freely; must not install)."""
    return HAVE_NATS


def validate_config(platform_config) -> bool:
    extra = getattr(platform_config, "extra", None) or {}
    return bool(extra.get("wake") or extra.get("servers") or extra.get("stream"))


def make_adapter_factory(factory_fn):
    """Wrap the PlatformConfig->adapter factory: a bad config fails the platform, not the gateway."""
    def _factory(platform_config):
        try:
            return factory_fn(platform_config)
        except Exception:
            logger.exception("[jetstream] adapter construction refused (bad config?)")
            return None
    return _factory


def _build_class():
    """Subclass BasePlatformAdapter lazily: the gateway import happens the first time an
    adapter is actually built (never at plugin load — CLI/cron/dashboard processes import
    this module too and must not pay for gateway imports)."""
    from gateway.platforms.base import BasePlatformAdapter

    class _Adapter(BasePlatformAdapter):
        def __init__(self, config, settings: Settings):
            from gateway.config import Platform
            super().__init__(config, Platform("jetstream"))
            self.settings = settings
            self._bus: Optional[NatsBus] = None
            self._pipeline: Optional[WakePipeline] = None
            self._ledger = WakeLedger(_plugin_data_dir() / "wake-claims.db")
            self._profile_name = _profile_name()
            self._watches: Optional[WatchRegistry] = None
            self._last_error: Optional[Dict[str, Any]] = None
            self._hb_last: float = 0.0
            self._runtime_subs: Dict[str, Any] = {}   # hjs-tr9: name -> live sub (drain on unregister)
            self._runtime_names: set = set()           # bound runtime route names (status source tag)
            self._wake_durables: Dict[str, str] = {}   # sys-zga2wb: route name -> bound durable (status inventory source)

        async def connect(self, *, is_reconnect: bool = False) -> bool:
            if self._bus is not None and self._bus.connected:
                return True
            # hjs-tr9: runtime routes (jetstream_wake) join config routes at bind —
            # expired rows self-retire first, and the merged list passes the SAME
            # subscribe_allowed filter below, so a runtime route is never privileged.
            runtime_routes = self._load_runtime_routes()
            runtime_names = {r.name for r in runtime_routes}
            merged = list(self.settings.wake) + runtime_routes
            routes = [r for r in merged
                      if r.subject in self.settings.subscribe_allowed
                      or matches_any(r.subject, self.settings.subscribe_allowed)]
            dropped = len(merged) - len(routes)
            self._runtime_names = {r.name for r in routes} & runtime_names
            self._wake_durables = {r.name: r.durable for r in routes}
            if dropped:
                logger.warning("[jetstream] %d wake route(s) outside subscribe_allowed — ignored", dropped)
            if not routes:
                logger.info("[jetstream] connected (publish-only: no wake routes configured)")
            hb = int(getattr(self.settings, "heartbeat_s", 0) or 0)
            hsubj = str(getattr(self.settings, "heartbeat_subject", "") or "").strip()
            if hb and not hsubj:
                logger.warning("[jetstream] heartbeat_s set but heartbeat_subject empty — heartbeat DISABLED (fail closed)")
                self.settings.heartbeat_s = 0
            elif hb and not SubjectPolicy([*self.settings.publish_allowed, hsubj]).allows(hsubj):
                logger.warning("[jetstream] heartbeat_subject %s not in publish_allowed — heartbeat DISABLED (fail closed)", hsubj)
                self.settings.heartbeat_s = 0
            self._last_error = None
            self._bus = NatsBus(self.settings, self._profile_name, error_cb=self._note_error)
            self._pipeline = WakePipeline(
                subscribe_allowed=self.settings.subscribe_allowed,
                ledger=self._ledger, dispatch=self._dispatch,
                profile_name=self._profile_name, nonce=GATEWAY_NONCE)
            self._reconcile_lost()
            self._watches = WatchRegistry(
                policy=SubjectPolicy(self.settings.subscribe_allowed),
                open_sub=self._bus.subscribe_ephemeral,
                close_sub=lambda sub: sub.unsubscribe(),
                inject=self._inject_to_session)
            try:
                await self._bus.connect()
                for r in routes:
                    sub = await self._bus.subscribe_wake(
                        subject=r.subject, queue=r.durable,  # queue name == durable consumer name
                        on_message=lambda msg, route=r: self._pipeline.handle_message(msg, route))
                    if r.name in self._runtime_names:
                        self._runtime_subs[r.name] = sub
                self._seed_route_stats(routes)
                self._sweep_task = asyncio.create_task(self._sweep_loop())
            except Exception:
                logger.exception("[jetstream] connect failed; platform stays down (gateway healthy)")
                self._bus = None
                return False
            self._mark_connected()
            self._write_metrics()
            with _ACTIVE_LOCK:
                _ACTIVE.add(self)
            return True

        _watch_keys: Dict[str, str] = {}

        def _reconcile_lost(self) -> None:
            """hjs-25g: a claimed-never-done ledger row past the reclaim window is the
            at-rest fingerprint of a crash between dispatch and ack — the wake is gone
            (the server already acked it). Say so loudly once at startup, and count it
            so the loss survives into every status surface."""
            try:
                rows = self._ledger.reconcile_lost()
            except Exception:
                logger.debug("[jetstream] startup reconcile failed", exc_info=True)
                return
            for key, route, claimed_at in rows:
                logger.warning("[jetstream] wake LOST to crash before restart: route=%s "
                               "claim=%s claimed_at=%s (acked pre-crash, server will not "
                               "redeliver)", route or "?", key[:48],
                               time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(claimed_at)))
                if self._pipeline:
                    self._pipeline.note_lost(route or "?")

        def _seed_route_stats(self, routes) -> None:
            """Every bound route gets a stats row at connect (hjs-25g): absent-vs-zero
            becomes explicit — a zero row means idle-but-alive, an absent row means
            the platform never bound."""
            if not self._pipeline:
                return
            for r in routes:
                self._pipeline._stat(r.name, "seed", 0.0, attempted=False)

        def _load_runtime_routes(self):
            """hjs-tr9: load jetstream_wake routes for bind — max_age sweep first
            (abandoned agent routes self-retire), junk rows named loudly, nothing silent."""
            store = RuntimeRouteStore(_plugin_data_dir() / STORE_FILENAME)
            for n in store.sweep():
                logger.info("[jetstream] runtime wake route %s past max_age — self-retired", n)
            routes, problems = store.wake_routes()
            for n, why in problems:
                logger.warning("[jetstream] runtime wake route %s skipped: %s", n, why)
            return routes

        async def add_runtime_route(self, route) -> None:
            """Live-bind a freshly registered runtime route (no gateway restart).
            Runs on the bus loop (tools hop via _on_bus_loop).

            hjs-a7i: over an existing name the prior sub is drained only AFTER the
            new bind succeeds — a failed rebind restores the prior sub, so a refused
            update never destroys the working route it was replacing. Drain failure
            inverts: the NEW sub is drained and the old stays live (two live subs
            on one durable would double-dispatch)."""
            if self._bus is None or self._pipeline is None or not self._bus.connected:
                raise RuntimeError("platform not connected")
            prior = self._runtime_subs.get(route.name)
            sub = await self._bus.subscribe_wake(
                subject=route.subject, queue=route.durable,
                on_message=lambda msg: self._pipeline.handle_message(msg, route))
            if prior is not None and prior is not sub:
                try:
                    await prior.drain()
                except Exception:
                    try:
                        await sub.unsubscribe()
                    except Exception:
                        pass
                    logger.warning("[jetstream] runtime route %s: prior sub drain failed; "
                                   "new sub dropped, old route left live", route.name)
                    return
            self._runtime_subs[route.name] = sub
            self._runtime_names.add(route.name)
            self._wake_durables[route.name] = route.durable
            self._pipeline._stat(route.name, "seed", 0.0, attempted=False)

        async def remove_runtime_route(self, name: str) -> None:
            self._runtime_names.discard(name)
            durable = self._wake_durables.pop(name, None)
            sub = self._runtime_subs.pop(name, None)
            if sub is None and durable is None:
                return  # idempotent: never bound here (or already gone)
            # hjs-rb1: retire by QUEUE identity on the bus — a handle captured
            # before an internal rebuild is stale (the bus re-bound a fresh
            # generation); queue identity always finds the live sub.
            if durable is not None and self._bus is not None:
                await self._bus.retire_wake(durable)
                return
            if sub is None:
                return
            try:
                await sub.drain()
            except Exception:
                try:
                    await sub.unsubscribe()
                except Exception:
                    pass

        def _note_error(self, exc) -> None:
            self._last_error = {"ts": time.time(), "msg": str(exc)[:200]}

        def status(self) -> Dict[str, Any]:
            """Watchability surface (hjs-htk): what a session/tool/monitor can ask without
            a jsz client. Distinguishes idle from broken via per-route counters + clocks."""
            hb = getattr(self.settings, "heartbeat_s", 0)
            st = {
                "connected": bool(self._bus and self._bus.connected),
                # hjs-plm: fresh-but-never-swept metrics once looked like attempted=0 idle;
                # 0.0 now explicitly means the 60s sweep loop has not completed a pass.
                "last_sweep_ts": getattr(self, "_last_sweep", 0.0),
                "stream": self.settings.stream,
                "servers": list(self.settings.servers),
                "reconnect_count": self._bus.reconnect_count if self._bus else 0,
                "routes": (tag_sources(self._pipeline.stats_snapshot(),
                                       self._runtime_names) if self._pipeline else {}),
                "watches": len(self._watches._watches) if self._watches else 0,
                "heartbeat_s": hb,
            }
            if self._last_error:
                st["last_error"] = self._last_error
            # hjs-rb1: retrying_since appears exactly while the bus supervisor is
            # actively retrying an outage (not as a decoration after the fact).
            rs = self._bus.retrying_since() if self._bus is not None else None
            if rs:
                st["retrying_since"] = rs
            if self.settings.lifecycle_emit:
                try:
                    from .hooks import tap_stats
                    st["lifecycle"] = tap_stats()
                except Exception:
                    pass
            return st

        async def consumer_inventory(self) -> Any:
            """sys-zga2wb: server-side wake-consumer shape (mode/deliver_subject/pending)
            for the durables this adapter bound — consumer LIST rows carry no state, so
            per-durable consumer_info at query time is the only source. Disconnected or
            wake-less adapter -> [] (the connected flag next to it is the explanation)."""
            if not (self._bus and self._bus.connected) or not self._wake_durables:
                return []
            return await self._bus.consumer_inventory(self._wake_durables.values())

        def _write_metrics(self) -> None:
            """Mirror status() into the gateway platform state so it survives without
            the tool (dashboard, files, any external collector). Never raises."""
            try:
                self._write_runtime_status_safe("metrics", platform_metrics=self.status())
            except Exception:
                logger.debug("[jetstream] metrics write failed", exc_info=True)

        async def _heartbeat(self) -> None:
            hb = getattr(self.settings, "heartbeat_s", 0)
            subject = str(getattr(self.settings, "heartbeat_subject", "") or "").strip()
            if not hb or not subject or not (self._bus and self._bus.connected):
                return
            now = time.time()
            if now - getattr(self, "_hb_last", 0) < hb:
                return
            self._hb_last = now
            st = self.status()
            st["kind"] = "hermes-jetstream.heartbeat"
            st["profile"] = self._profile_name
            st["ts"] = now
            st.pop("servers", None)
            try:
                import json
                await self._bus.publish(subject, json.dumps(st, default=str).encode())
            except Exception:
                logger.warning("[jetstream] heartbeat publish failed", exc_info=True)

        async def _sweep_once(self) -> None:
            """One sweep pass, extracted for tests (hjs-plm)."""
            if self._watches:
                await self._watches.sweep()
            self._ledger.prune()  # keep wake-claims.db bounded (7d done rows)
            self._last_sweep = time.time()  # hjs-plm: freshness clock
            self._write_metrics()
            await self._heartbeat()

        async def _sweep_loop(self) -> None:
            while True:
                await asyncio.sleep(60)
                try:
                    await self._sweep_once()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception("[jetstream] watch sweep failed")

        async def _inject_to_session(self, session_ref: str, text: str) -> bool:
            """Watch fires -> inject into the bound session via the plugin ctx rail
            (consent-gated: ctx.inject_message enforces allow_gateway_injection itself).
            session_ref is the dispatch session_id; injection wants a session_key, so
            try it raw first, else resolve via the live gateway's session store (cached)."""
            ctx = _PLUGIN_CTX[0] if _PLUGIN_CTX else None
            if ctx is None:
                return False
            ref = self._watch_keys.get(session_ref, session_ref)
            try:
                if ctx.inject_message(text, role="user", session_key=ref):
                    return True
            except Exception:
                logger.debug("[jetstream] inject failed for %s", ref[:32], exc_info=True)
            try:  # session_id -> session_key via the injector's owning gateway runner
                from hermes_cli.plugins import get_plugin_manager
                inj = getattr(get_plugin_manager(), "_gateway_message_injector", None)
                store = getattr(inj[0], "async_session_store", None) if inj else None
                entry = await store.lookup_by_session_id(session_ref) if store else None
                if entry and entry.session_key:
                    self._watch_keys[session_ref] = entry.session_key
                    return bool(ctx.inject_message(text, role="user", session_key=entry.session_key))
            except Exception:
                logger.debug("[jetstream] session_id resolution failed", exc_info=True)
            return False

        async def _dispatch(self, route, prompt: str) -> str:
            """Return a wake-pipeline admission status (see wake.ACKABLE_STATUSES):
            'accepted' only once the gateway durably holds this event; 'retry_refused'
            makes the pipeline nack + release the ledger claim (sys-ifgh0t.8)."""
            if route.job:
                await self._fire_event_job(route, prompt)
                return "accepted"
            if not self._message_handler:
                raise RuntimeError("gateway message handler not attached yet")  # -> redelivery
            chat_id = f"jetstream:{route.name}"
            source = self.build_source(chat_id=chat_id, chat_name=f"jetstream/{route.name}",
                                       chat_type="jetstream", user_id=f"jetstream:{route.name}",
                                       user_name=route.name)
            event = _message_event(text=prompt, source=source)
            await self.handle_message(event)
            # BasePlatformAdapter's durable-admission signal: True iff the event is
            # running under the session guard or durably queued (shared-runtime FIFO,
            # busy slot, burst commit). False = refused/draining: nack, don't ack.
            return "accepted" if getattr(event, "_gateway_accepted", False) else "retry_refused"

        async def _fire_event_job(self, route, prompt: str) -> None:
            """Event job: fire a cron job on this event (webhook cron_job semantics:
            transient per-run context, job's own prompt/skills/model/delivery apply,
            at-most-once claiming inside the cron layer; bad job ref -> logged, acked,
            same as webhook — a redelivery storm can't revive a deleted job).
            Queued, not awaited — a run is minutes long (webhook 202 contract).
            A wake landing while a lap is in flight QUEUES instead of dropping: the cron
            layer's run-now marker (trigger_job) is the durable work item (hjs-wakeq)."""
            import asyncio
            from tools.cronjob_tools import execute_job_for_event
            from cron.jobs import trigger_job

            async def _run():
                try:
                    context = (f"This run was triggered by JetStream event on '{route.subject}' "
                               f"via route '{route.name}' (not the schedule).\n\n{prompt}")
                    with self._profile_scope(route.profile):
                        # to_thread copies contextvars, so the profile scope follows (webhook precedent).
                        verdict, reason = await asyncio.to_thread(
                            deliver_event_fire, route.job, context,
                            execute_job_for_event, trigger_job)
                    if verdict == "fired":
                        return
                    if verdict == "queued":
                        logger.info("[jetstream] event job=%s route=%s queued behind in-flight "
                                    "lap (durable run-now intent; drains as one extra fire)",
                                    route.job, route.name)
                    else:
                        logger.warning("[jetstream] event job=%s route=%s incomplete: %s",
                                       route.job, route.name, reason)
                except Exception:
                    logger.exception("[jetstream] event job=%s route=%s failed", route.job, route.name)

            task = asyncio.create_task(_run())
            self._background_tasks = getattr(self, "_background_tasks", set())
            self._background_tasks.add(task)
            task.add_done_callback(self._background_tasks.discard)

        @staticmethod
        def _profile_scope(profile: str):
            from contextlib import nullcontext
            if not profile:
                return nullcontext()
            from gateway.run import _profile_runtime_scope
            from hermes_cli.profiles import get_profile_dir
            return _profile_runtime_scope(get_profile_dir(profile))

        async def disconnect(self) -> None:
            task = getattr(self, "_sweep_task", None)
            if task:
                task.cancel()
                self._sweep_task = None
            if self._watches:
                await self._watches.close_all()
            self._watches = None
            if self._bus:
                await self._bus.stop()
                self._bus = None
            self._runtime_subs.clear()  # bus.stop drained everything; handles are stale
            with _ACTIVE_LOCK:
                _ACTIVE.discard(self)
            self._mark_disconnected()
            self._ledger.close()

        async def send(self, chat_id: str, content: str, reply_to: Optional[str] = None,
                       metadata: Optional[Dict[str, Any]] = None):
            from gateway.platforms.base import SendResult
            logger.debug("[jetstream] send no-op (inbound-event platform); chat_id=%s", chat_id)
            return SendResult(success=True)

        async def get_chat_info(self, chat_id: str) -> Dict[str, Any]:
            return {"name": f"jetstream/{chat_id}", "type": "jetstream"}

    return _Adapter


def _message_event(**kwargs):
    from gateway.platforms.event import MessageEvent, MessageType
    kwargs.setdefault("message_type", MessageType.TEXT)
    return MessageEvent(**kwargs)


def _plugin_data_dir():
    from pathlib import Path
    try:
        from plugins.plugin_storage import plugin_data_dir
        return plugin_data_dir("hermes-jetstream")
    except Exception:
        import os
        home = os.environ.get("HERMES_HOME") or os.path.expanduser("~/.hermes")
        p = Path(home) / "plugin-data" / "hermes-jetstream"
        p.mkdir(parents=True, exist_ok=True)
        return p


def _profile_name() -> str:
    import os
    if os.environ.get("HERMES_PROFILE"):
        return os.environ["HERMES_PROFILE"]
    try:
        from hermes_constants import get_hermes_home
        return get_hermes_home().name if get_hermes_home().name != ".hermes" else "default"
    except Exception:
        return "default"


_ACTIVE_CLASS: list = []


def active_buses():
    """Live NatsBus objects from connected adapters in this process (tool fast path)."""
    with _ACTIVE_LOCK:
        return [a._bus for a in _ACTIVE if getattr(a, "_bus", None) is not None]


def active_watch_registries():
    with _ACTIVE_LOCK:
        return [a._watches for a in _ACTIVE if getattr(a, "_watches", None) is not None]


def active_adapters():
    """Live adapters (hjs-tr9: jetstream_wake live rebind reaches add/remove_runtime_route)."""
    with _ACTIVE_LOCK:
        return list(_ACTIVE)


def build_adapter(platform_config, settings: Settings):
    """Factory entry (PlatformConfig -> adapter)."""
    if not _ACTIVE_CLASS:
        _ACTIVE_CLASS.append(_build_class())
    return _ACTIVE_CLASS[0](platform_config, settings)


def shutdown_active_adapters() -> None:
    """Best-effort teardown on plugin unload; the running loop may be gone."""
    with _ACTIVE_LOCK:
        adapters = list(_ACTIVE)
    for a in adapters:
        try:
            loop = asyncio.get_event_loop()
            if loop.is_running():
                loop.create_task(a.disconnect())
        except Exception:
            pass
