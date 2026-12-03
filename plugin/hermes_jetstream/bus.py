"""NATS connection supervisor: one connection, wake consumers as tasks, never raises into the loop.

Every callback funnels through _safe() — an exception here must degrade to a log line, never
propagate into the gateway event loop (a plugin crash takes the gateway's whole session roster).
"""
from __future__ import annotations

import asyncio
import inspect
import logging
import time
from typing import Any, Callable, Coroutine, Dict, List, Optional

logger = logging.getLogger("hermes_jetstream.bus")


async def _maybe_await(fn) -> None:
    r = fn()
    if inspect.isawaitable(r):
        await r

try:
    import nats
    from nats.errors import Error as NatsError
    from nats.js.errors import NotFoundError
    HAVE_NATS = True
except ImportError:
    HAVE_NATS = False


async def consumer_inventory(js, stream: str, durables) -> List[Dict[str, Any]]:
    """sys-ywcfn4: the per-durable query behind NatsBus.consumer_inventory, split out
    so the CLI/cron status fallback can run the same truth over an ephemeral connect.
    NotFound is a binding verdict, not an error; delivered.stream_seq/last_active are
    server-side proof-of-life — in-process counters reset on restart, these don't."""
    from nats.js.errors import NotFoundError
    rows = []
    for name in sorted(set(durables)):
        try:
            info = await js.consumer_info(stream, name)
        except NotFoundError:
            rows.append({"durable": name, "mode": "missing"})
            continue
        deliver = getattr(getattr(info, "config", None), "deliver_subject", None)
        delivered = getattr(info, "delivered", None)
        rows.append({
            "durable": name,
            "mode": "push" if deliver else "pull",
            "deliver_subject": deliver,
            # nats-py ground truth for "a subscriber is live on it right now";
            # existence alone lies (pull squatter, dead gateway's durable).
            "push_bound": getattr(info, "push_bound", None),
            "num_pending": getattr(info, "num_pending", None),
            "num_ack_pending": getattr(info, "num_ack_pending", None),
            "delivered_stream_seq": getattr(delivered, "stream_seq", None),
            "delivered_last_active": getattr(delivered, "last_active", None),
        })
    return rows


class NatsBus:
    def __init__(self, settings, profile_name: str,
                 disconnected_cb: Optional[Callable[[], None]] = None,
                 reconnected_cb: Optional[Callable[[], None]] = None,
                 error_cb: Optional[Callable[[Any], None]] = None):
        self.settings = settings
        self.profile_name = profile_name
        self._nc = None
        self._js = None
        self._loop: Optional["asyncio.AbstractEventLoop"] = None
        self._subs: List[Any] = []
        self._closing = False
        self._disconnected_cb = disconnected_cb
        self._reconnected_cb = reconnected_cb
        self._error_cb_user = error_cb
        # hjs-2qk: incident forensics need a log trail, not just a live state surface.
        self._down_since: Optional[float] = None
        self.reconnect_count = 0
        # hjs-rb1: wake subscriptions are recorded (by queue = durable identity,
        # unique per consumer) so an internal rebuild can re-bind them; the
        # supervisor task keeps the connection alive for the bus's whole
        # lifetime, independent of nats-py's own reconnect task.
        self._wake_specs: Dict[str, Dict[str, Any]] = {}
        self._sub_by_queue: Dict[str, Any] = {}
        self._sup_task: Optional["asyncio.Task"] = None
        self._dead_task_logged: Optional[int] = None
        self._sup_restarts = 0
        self._ignore_disc_cb = False

    async def _on_disconnected(self) -> None:
        # nats-py fires this on intentional close() too — only the unplanned kind
        # is an incident worth a WARNING (stop() sets _closing first).
        # _ignore_disc_cb: nats-py's _close fires disconnected_cb UNCONDITIONALLY,
        # so the deliberate close of a superseded client inside _rebuild would
        # otherwise re-stamp the outage on a healthy bus (council F1).
        if not self._closing and not self._ignore_disc_cb:
            self._down_since = time.monotonic()
            logger.warning("[jetstream] disconnected from %s", self.settings.servers)
        if self._disconnected_cb is not None:
            await _maybe_await(self._disconnected_cb)

    async def _on_reconnected(self) -> None:
        self.reconnect_count += 1
        down = time.monotonic() - self._down_since if self._down_since else 0.0
        self._down_since = None
        logger.info("[jetstream] reconnected (after %.1fs down, reconnect_count=%d)",
                    down, self.reconnect_count)
        if self._reconnected_cb is not None:
            await _maybe_await(self._reconnected_cb)

    async def _error_cb(self, exc) -> None:
        logger.warning("[jetstream] client error: %s", exc)
        if self._error_cb_user is not None:
            try:
                self._error_cb_user(exc)
            except Exception:
                logger.debug("[jetstream] error_cb failed", exc_info=True)

    @property
    def connected(self) -> bool:
        return self._nc is not None and not self._nc.is_closed

    def retrying_since(self) -> Optional[str]:
        """Start of the current outage as ISO-8601 UTC, or None when connected
        (hjs-rb1). Not decoration: it is set exactly while the supervisor is
        treating the down state as work (est-vzqhn — before this, a down bus
        could sit with a display timestamp and no active retry)."""
        if self._down_since is None:
            return None
        ts = time.time() - (time.monotonic() - self._down_since)
        return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts))

    @property
    def jetstream(self):
        return self._js

    @property
    def loop(self):
        """The event loop this connection is bound to (for run_coroutine_threadsafe).

        Captured at connect(): nats-py binds its transport to the loop running
        connect() but never stores it on the client (no `_loop` attribute), so
        reading the instance attribute is the only correct source. None after
        close(). (hjs-c81 dogfood: reading `_nc._loop` was always None, which
        silently disabled the lifecycle tap and forced every tool call onto the
        ephemeral fallback.)
        """
        return self._loop if (self._nc is not None and not self._nc.is_closed) else None

    def _client_kwargs(self) -> Dict[str, Any]:
        reconnect = self.settings.reconnect_attempts != 0
        kwargs: Dict[str, Any] = dict(
            name=f"hermes-jetstream:{self.profile_name}",
            allow_reconnect=reconnect,
            reconnect_time_wait=self.settings.reconnect_wait_s,
            max_reconnect_attempts=self.settings.reconnect_attempts if reconnect else 1,
            connect_timeout=self.settings.connect_timeout_s,
            no_echo=True,  # same-connection loop guard (cross-connection guard = nonce ledger)
            error_cb=self._error_cb,  # logger, never nats-py's stderr default
            disconnected_cb=self._on_disconnected,  # logs + counts (hjs-2qk)
            reconnected_cb=self._on_reconnected,
        )
        # hjs-rb1: bound the silent-death window. nats-py 2.16 exposes only the
        # PING cadence; staleness fires after ~3 missed rounds, so detection is
        # ~3x ping_interval_s for a half-closed transport (no RST: netns
        # teardown can leave a zombie) — the est-vzqhn incident lost 52s to
        # detection at the 120s default interval. 0 defers to the library.
        ping_interval = int(getattr(self.settings, "ping_interval_s", 0) or 0)
        if ping_interval > 0:
            kwargs["ping_interval"] = ping_interval
        kwargs.update(self.settings.auth_kwargs())
        if self.settings.tls_enabled:
            kwargs["tls"] = self.settings.tls_kwargs()["tls"]
        return kwargs

    async def _open_client(self):
        """One fresh, fully-connected nats-py client (or raise with the
        half-built instance already closed)."""
        nc = nats.NATS()
        try:
            await nc.connect(self.settings.servers, **self._client_kwargs())
        except BaseException:
            try:
                await nc.close()
            except BaseException:
                pass  # half-open transport can raise CancelledError from wait_closed
            raise
        return nc

    async def connect(self) -> None:
        if not HAVE_NATS:
            raise RuntimeError("nats-py is not installed; pip install 'nats-py>=2.7'")
        # NATS() + nc.connect() (not module-level connect) so the instance is
        # reachable to close() when connect raises: nats-py spawns its reconnect
        # task BEFORE auth/TLS failures surface, and a refused client that is
        # never closed retries forever in the background (auth_matrix proved it).
        self._nc = await self._open_client()
        self._js = self._nc.jetstream()
        self._loop = asyncio.get_running_loop()
        self._ensure_supervisor()
        logger.info("[jetstream] connected to %s (stream=%s)", self.settings.servers, self.settings.stream)

    # ---- reconnect supervisor (hjs-rb1) -------------------------------------
    # nats-py's own reconnect task catches only (NoServersError, OSError,
    # Error, TimeoutError) and CancelledError; anything else escapes the task
    # and the exception is NEVER retrieved. Field proof (estate est-vzqhn,
    # 2026-12-03): the ECONNREFUSED retry stream died at T+43s (17 attempts)
    # while the broker stayed down for 11.2 more minutes — nothing retried,
    # nothing logged, and recovery waited 25 minutes for a platform connect
    # pass (an 11-minute outage became a 29.75-minute heartbeat silence and a
    # P1 watchdog page). The bus therefore treats reconnect as its own
    # obligation: while DOWN, retry actively with capped backoff and re-bind
    # every recorded wake consumer, instead of merely displaying `retrying_since`.

    def _ensure_supervisor(self) -> None:
        if self._sup_task is None or self._sup_task.done():
            self._sup_task = asyncio.create_task(self._supervise_reconnect())
            self._sup_task.add_done_callback(self._supervisor_died)

    def _supervisor_died(self, task: "asyncio.Task") -> None:
        """hjs-rb1 one layer up: this fix must not itself fail the way the bug
        it fixes did — silent permanent give-up. Unexpected death is loud and
        respawns, bounded (a crash-looping supervisor is a bug to read, not a
        hot loop to drown)."""
        if self._closing or task.cancelled():
            return
        exc = task.exception()
        if exc is None:
            return
        if self._sup_restarts >= 5:
            logger.error("[jetstream] reconnect supervisor gave up after %d "
                         "restarts: %r", self._sup_restarts, exc)
            return
        self._sup_restarts += 1
        logger.warning("[jetstream] reconnect supervisor crashed (%r) — "
                       "restarting (hjs-rb1)", exc)
        self._sup_task = None
        self._ensure_supervisor()

    async def _supervise_reconnect(self) -> None:
        base = float(getattr(self.settings, "reconnect_wait_s", 2) or 2)
        while not self._closing:
            try:
                # Poll cadence is the retry pace; an alive nats-py task is
                # watched at the same rate so its death is caught within one
                # tick (it retries every reconnect_time_wait anyway).
                await asyncio.sleep(base)
            except asyncio.CancelledError:
                return
            if self._closing:
                return
            await self._supervise_tick()

    async def _supervise_tick(self) -> None:
        """One observation pass (hjs-rb1) — split out so tests drive the
        decision table directly. Verified against nats-py 2.16 source:
        `force_reconnect()` early-returns silently UNLESS connected
        (`if self.is_closed or self.is_reconnecting or not self.is_connected:
        return`), so a "nudge" can never wake the zombie states this branch
        faces — zombies rebuild, loudly (council F4)."""
        nc = self._nc
        if nc is None or nc.is_connected:
            return
        if nc.is_closed:
            await self._rebuild()
            return
        task = getattr(nc, "_reconnection_task", None)
        if task is not None:
            if not task.done():
                return  # nats-py is actively retrying — error_cb stream proves it
            self._log_dead_reconnect_task(nc)
            await self._rebuild()
            return
        if not nc.is_reconnecting:
            logger.warning("[jetstream] client zombie: disconnected with no "
                           "reconnect task — rebuilding (hjs-rb1)")
            await self._rebuild()

    def _log_dead_reconnect_task(self, nc) -> None:
        """Surface WHY nats-py stopped retrying (the task exception is otherwise
        never retrieved and vanishes). Logged once per dead task, not per tick."""
        task = getattr(nc, "_reconnection_task", None)
        if task is None or not task.done() or id(task) == self._dead_task_logged:
            return
        self._dead_task_logged = id(task)
        try:
            exc = task.exception()
        except (asyncio.CancelledError, asyncio.InvalidStateError):
            exc = None
        logger.warning("[jetstream] nats-py reconnect task died (%s) — "
                       "bus supervisor taking over (hjs-rb1)",
                       repr(exc) if exc else "cancelled/unknown")

    async def _close_quietly(self, nc) -> None:
        """Close a superseded client WITHOUT letting nats-py's unconditional
        disconnected_cb re-stamp the outage (council F1)."""
        self._ignore_disc_cb = True
        try:
            await nc.close()
        except BaseException:
            pass
        finally:
            self._ignore_disc_cb = False

    async def _rebuild(self) -> None:
        """Fresh client + re-bind of every recorded wake consumer, retried until
        connected (or stop()). Raises nothing. Backoff (exponential, capped at
        `reconnect_max_wait_s`) paces errors that SURFACE to us — auth flips,
        TLS, consumer-domain refusals; a plain down broker parks nats-py's
        initial connect inside its own retry loop, which beats error_cb at
        `reconnect_wait_s` and resumes this coroutine the moment the server is
        back (council F5: the field's own outage rides the library cadence,
        NOT the backoff)."""
        delay = float(getattr(self.settings, "reconnect_wait_s", 2) or 2)
        cap = float(getattr(self.settings, "reconnect_max_wait_s", 30.0) or 30.0)
        while not self._closing:
            old_nc, old_js, old_subs, old_by_q, nc = (
                self._nc, self._js, self._subs, self._sub_by_queue, None)
            try:
                nc = await self._open_client()
                self._nc, self._js = nc, nc.jetstream()
                self._subs, self._sub_by_queue = [], {}
            except asyncio.CancelledError:
                # stop() mid-rebuild: close the client we built AND the
                # superseded old one — neither may leak (council F7).
                if nc is not None:
                    await self._close_quietly(nc)
                if old_nc is not None and old_nc is not nc:
                    await self._close_quietly(old_nc)
                return
            except Exception as exc:
                self._nc, self._js = old_nc, old_js
                self._subs, self._sub_by_queue = old_subs, old_by_q
                if nc is not None:
                    await self._close_quietly(nc)
                logger.warning("[jetstream] supervisor reconnect failed: %s — retrying in %.0fs "
                               "(hjs-rb1)", exc, delay)
                try:
                    await asyncio.sleep(delay)
                except asyncio.CancelledError:
                    return
                delay = min(delay * 2, cap)
                continue
            # Connected on the new client. Re-bind wake consumers one by one:
            # a single failing consumer (durable drift, stream perms) logs and
            # continues — it must not black out the whole wake lane nor tear
            # down the healthy connection we just won (council F6).
            # hjs-rb1 scope: wake consumers only. Core subs (jetstream_watch)
            # are replayed by the LIBRARY reconnect path but not across a
            # supervisor rebuild — watches must be re-registered after a
            # `supervisor rebuilt` line (documented in CONFIG-REFERENCE).
            for spec in list(self._wake_specs.values()):
                if spec["queue"] not in self._wake_specs:
                    continue  # retired during an earlier re-bind (council F2)
                try:
                    await self.subscribe_wake(**spec)
                except Exception as exc:
                    logger.warning("[jetstream] wake re-bind failed subject=%s queue=%s: %s "
                                   "— lane continues (hjs-rb1)",
                                   spec["subject"], spec["queue"], exc)
            self._loop = asyncio.get_running_loop()
            self._dead_task_logged = None
            try:
                await self._on_reconnected()
            except Exception as exc:
                logger.error("[jetstream] connected hook failed after rebuild: %r "
                             "— connection retained (hjs-rb1)", exc)
            logger.info("[jetstream] supervisor rebuilt connection — %d wake sub(s) "
                        "re-bound (hjs-rb1)", len(self._subs))
            if old_nc is not None and old_nc is not nc:
                await self._close_quietly(old_nc)
            return

    async def publish(self, subject: str, payload: bytes,
                      headers: Optional[Dict[str, str]] = None) -> Any:
        if self._js is None:
            raise RuntimeError("jetstream not connected")
        return await self._js.publish(subject, payload, timeout=5.0, headers=headers or None)

    async def subscribe_wake(self, *, subject: str, queue: str,
                             on_message: Callable[[Any], Coroutine]) -> Any:
        """Durable push consumer, manual ack: at-least-once with explicit ack discipline.
        nats-py law: for a queue sub the QUEUE NAME is the durable consumer name (single
        identity for deliver_group/durable/queue) — 'queue' below is that identity.
        Server-side storm rails: max_deliver + backoff + max_ack_pending via ConsumerConfig."""
        from nats.js.api import ConsumerConfig
        from nats.js.errors import NotFoundError

        async def _cb(msg) -> None:
            try:
                await on_message(msg)
            except Exception:
                logger.exception("[jetstream] wake callback failed (message redelivers)")

        cfg = ConsumerConfig(
            max_deliver=5,          # server law: must exceed len(backoff)
            ack_wait=120,           # wake dispatch is seconds; agent RUNS are fire-and-forget
            max_ack_pending=100,    # consumer-side backpressure
            backoff=[1.0, 5.0, 30.0, 120.0],
        )
        # nats-py >=2.16 law: subscribe_bind requires config.deliver_subject
        # whenever the durable already exists — the new-inbox branch runs only
        # on first create. A push consumer's deliver subject is immutable, so
        # the server's value is the only legal one: look it up and hand it back.
        try:
            info = await self._js.consumer_info(self.settings.stream, queue)
        except NotFoundError:
            info = None
        if info is not None:
            server_subject = getattr(info.config, "deliver_subject", None)
            if server_subject:
                cfg.deliver_subject = server_subject
        was_registered = queue in self._wake_specs
        sub = await self._js.subscribe(
            subject, queue=queue, cb=_cb, durable=queue, stream=self.settings.stream,
            manual_ack=True,
            config=cfg,
        )
        if was_registered and queue not in self._wake_specs:
            # retire_wake landed while this subscribe was in flight (hjs-rb1,
            # council F2): a retirement ALWAYS wins — drain the fresh
            # generation, do not re-record the dead spec, or the retired route
            # would resurrect on every future rebuild.
            try:
                await sub.drain()
            except Exception:
                try:
                    await sub.unsubscribe()
                except Exception:
                    pass
            return sub
        self._subs.append(sub)
        # hjs-rb1: record the recipe, keyed by the durable/queue identity, so a
        # supervisor rebuild can re-bind this consumer without the adapter's help.
        self._wake_specs[queue] = {"subject": subject, "queue": queue,
                                   "on_message": on_message}
        self._sub_by_queue[queue] = sub
        return sub  # hjs-tr9: runtime unregister needs the handle (drain on demand)

    async def retire_wake(self, queue: str) -> None:
        """Stop one wake consumer by durable/queue identity (hjs-rb1). Unlike a
        caller-held sub handle, this stays correct across an internal rebuild:
        the CURRENT-generation subscription is what gets drained, and the spec
        goes too, so a rebuild after this will not resurrect the route.
        Idempotent: unknown queue retires nothing."""
        spec = self._wake_specs.pop(queue, None)
        sub = self._sub_by_queue.pop(queue, None)
        if spec is None and sub is None:
            return
        if sub in self._subs:
            self._subs.remove(sub)
        if sub is None:
            return
        try:
            await sub.drain()
        except Exception:
            try:
                await sub.unsubscribe()
            except Exception:
                pass

    async def consumer_inventory(self, durables) -> List[Dict[str, Any]]:
        """Server-side wake-consumer shape (sys-zga2wb): consumer LIST rows carry NO
        state, so per-durable consumer_info at query time is the only source for
        mode/deliver_subject/pending. NotFound -> mode=missing (the pull-squat class
        that cost the 10h outage stays visible instead of silent)."""
        if self._js is None:
            raise RuntimeError("jetstream not connected")
        return await consumer_inventory(self._js, self.settings.stream, durables)

    async def fetch(self, subject: str, *, timeout: float = 30.0, batch: int = 1,
                    config=None) -> List[Any]:
        """Server-held pull (no polling loop): one fetch() call blocks in the server up to timeout.
        Ephemeral pull consumer per call — no durable state, so a restart can't wedge it."""
        if self._js is None:
            raise RuntimeError("jetstream not connected")
        from nats.errors import TimeoutError as NatsTimeoutError
        psub = await self._js.pull_subscribe(subject, stream=self.settings.stream, config=config)
        try:
            return await psub.fetch(batch, timeout=timeout)
        except NatsTimeoutError:
            return []
        finally:
            try:
                await psub.unsubscribe()
            except Exception:
                pass

    async def subscribe_ephemeral(self, subject: str, cb) -> Any:
        """Live-only core subscription (no consumer state): in-session watches see events
        published AFTER the watch opens, never history — nats_fetch is the replay tool."""
        return await self._nc.subscribe(subject, cb=cb)

    async def stop(self) -> None:
        self._closing = True
        if self._sup_task is not None and not self._sup_task.done():
            self._sup_task.cancel()
            try:
                await self._sup_task
            except BaseException:
                pass  # CancelledError, or a late exception from a rebuild leg
        self._wake_specs = {}
        self._sub_by_queue = {}
        for sub in self._subs:
            try:
                await sub.drain()
            except Exception:
                try:
                    await sub.unsubscribe()
                except Exception:
                    pass
        self._subs.clear()
        if self._nc is not None:
            try:
                await self._nc.close()
            except Exception:
                logger.debug("[jetstream] close error (ignored)", exc_info=True)
        self._nc, self._js = None, None
