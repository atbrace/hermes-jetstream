#!/usr/bin/env python3
"""hjs-rb1 live falsifier: the bus supervisor recovers a dead connection even
when nats-py's own reconnect machinery is gone.

Estate incident est-vzqhn (2026-12-03): the ECONNREFUSED retry stream under a
real broker outage stopped after 17 attempts (~43s) — nats-py's reconnect task
died with an unretrieved exception and NOTHING retried for the remaining
25 minutes of the outage window. A unit test cannot pin that (it lives in
nats-py's task lifecycle), so this drill reproduces the STATE, not just the
timing race:

  Phase A  real outage, real policy: kill the server and prove the retry
           stream is still beating at T+50 (no give-up class).
  Phase B  simulated silent death (the field state, deterministically): swap
           the client's reconnect task for a failed one, restore the server,
           and prove the supervisor notices within a few ticks, rebuilds the
           connection, RE-BINDS the wake consumer, and serves a post-recovery
           publish.

Boots its own nats-server (NATS_BIN); ~70s wall. Exit 0 = both phases pass.
"""
import asyncio
import os
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "plugin"))
from hermes_jetstream.bus import NatsBus  # noqa: E402
from hermes_jetstream.config import Settings  # noqa: E402

BIN = os.environ.get("NATS_BIN", "")
PORT = os.environ.get("HJS_RB1_PORT", "14402")
SERVER = f"127.0.0.1:{PORT}"
STREAM = "RB1"
SUBJ, QUEUE = "haus.rb1.witness", "jetstream-rb1-witness"

if not BIN or not os.path.exists(BIN):
    print("SKIP: NATS_BIN unset or missing (live-drill gate)")
    sys.exit(0)

errors, reconnects, wakes = [], [], []
proc = None
SDIR = tempfile.mkdtemp(prefix="rb1-store-")  # same store across restarts, like a real broker


def boot(tag):
    global proc
    proc = subprocess.Popen(
        [BIN, "-p", PORT, "-js", "-sd", SDIR],
        stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
    time.sleep(1.5)


def note_err(e):
    errors.append((time.monotonic(), str(e)))


def note_reconnect():
    reconnects.append(time.monotonic())


async def on_wake(msg):
    wakes.append(msg.data.decode())
    await msg.ack()


def die(why):
    print(f"FAIL: {why}")
    if proc and proc.poll() is None:
        os.kill(proc.pid, signal.SIGKILL)
    sys.exit(1)


async def main():
    t0 = time.monotonic()

    def T():
        return f"[T+{time.monotonic() - t0:5.1f}]"

    boot("boot")
    s = Settings()
    s.servers = [f"nats://{SERVER}"]
    s.stream = STREAM
    bus = NatsBus(s, "rb1-drill", error_cb=note_err, reconnected_cb=note_reconnect)
    await bus.connect()
    await bus.jetstream.add_stream(name=STREAM, subjects=["haus.>"])
    await bus.subscribe_wake(subject=SUBJ, queue=QUEUE, on_message=on_wake)
    print(f"{T()} connected, stream + durable wake bound")

    # ---- Phase A: real outage; no give-up class --------------------------
    os.kill(proc.pid, signal.SIGKILL)
    print(f"{T()} server SIGKILLed")
    await asyncio.sleep(50)
    recent = [t for t, _ in errors if t - t0 > 30]
    if len(recent) < 5:
        die(f"retry stream died with the server (like est-vzqhn): "
            f"{len(errors)} total, {len(recent)} in last 20s")
    print(f"{T()} phase A OK — {len(errors)} retries, still beating at T+50")

    # ---- Phase B: the field state, deterministic -------------------------
    boot("restored")
    real_task = getattr(bus._nc, "_reconnection_task", None)
    if real_task is not None:
        real_task.cancel()  # the field left a DEAD task; the zombie one would "recover"
    dead = asyncio.Future()
    dead.set_exception(RuntimeError("simulated silent reconnect-task death"))
    bus._nc._reconnection_task = dead  # exactly what the field left behind
    print(f"{T()} injected dead reconnect task (field signature)")

    deadline = time.monotonic() + 30
    while not reconnects and time.monotonic() < deadline:
        await asyncio.sleep(0.25)
    if not reconnects:
        die("supervisor did not rebuild within 30s of broker recovery")
    print(f"{T()} supervisor rebuilt at T+{reconnects[0] - t0:.1f}")
    if bus.retrying_since():
        die(f"retrying_since leaked onto the healthy rebuilt bus: {bus.retrying_since()}")

    await bus.publish(SUBJ, b"post-recovery")
    deadline = time.monotonic() + 10
    while not wakes and time.monotonic() < deadline:
        await asyncio.sleep(0.1)
    if not wakes:
        die("wake consumer not re-bound: publish did not roundtrip after rebuild")
    print(f"{T()} wake roundtrip OK on the rebuilt connection ({wakes})")
    await bus.stop()
    os.kill(proc.pid, signal.SIGKILL)
    print("PASS: hjs-rb1 supervisor drill")


try:
    asyncio.run(main())
finally:
    if proc and proc.poll() is None:
        os.kill(proc.pid, signal.SIGKILL)
