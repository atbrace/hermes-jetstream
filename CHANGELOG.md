# Changelog

## Unreleased

- **Reconnect supervisor: the bus outlives its client library's retry task** (`hjs-rb1`): a broker outage of 11.2 minutes became a 29.75-minute wake blackout (estate incident est-vzqhn, 2026-12-03: retry stream beat for 43s, then 25 minutes of nothing while the broker was already back; the page cleared only on a platform restart) because nats-py's reconnect task died mid-outage with an unretrieved exception — 17 `ECONNREFUSED` retries, then permanent silence — and the plugin only reconnected when a later full platform restart rebuilt the adapter. The bus now supervises reconnection: while disconnected it ticks every `reconnect_wait_s`, and when the library's task stream stops beating (done-with-exception, or a zombie client with nothing retrying) it logs ONE line naming the exception and rebuilds the client itself, re-binding every wake consumer by durable identity (specs keyed by queue, so rebind is idempotent and retirement-aware), with capped-exponential backoff that never stops under `reconnect_attempts=-1`. Keepalive `ping_interval_s` (default 30s) bounds silent-death detection on half-closed transports; `reconnect_time_wait`/`connect_timeout` are now config-settable (previously dataclass-only); `jetstream_status` gained `retrying_since`, emitted exactly while retrying — it can no longer decorate a dead client. Runtime-route removal retires by queue identity, so an un-register after an internal rebind drains the live generation instead of a stale handle. Falsifiers: hermetic supervisor unit tests (decision table, backoff cap, rebind, retire) + `tests/reconnect_supervisor_drill.py` (real server SIGKILL, 50s outage no-give-up proof, injected dead-task rebuild with post-recovery wake roundtrip) wired into CI live.

- **CLI/cron `jetstream_status` answers from the server, not the state-file mirror** (`sys-ywcfn4`, hjs-cl3): the no-adapter path used to return a pointer to `gateway_state.json platforms.jetstream.metrics` — a mirror of IN-PROCESS counters that every restart zeros, so it read live wake routes as dead. It now queries JetStream per configured/runtime wake route (`bound`, `num_pending`, `num_ack_pending`, `delivered_stream_seq`, `delivered_last_active`; a missing durable consumer renders `not bound`, never an error) and reports the file only as an mtime-stamped stale-unverified mirror. `consumer_inventory` rows carry the same delivered truth on the live path. `bound` is a live push consumer (`push_bound`), not mere existence: a pull squatter or a restarting gateway's durable reports `exists` but unbound.

- **Wake ack gates on durable Hermes admission** (`sys-ifgh0t.8`): the pipeline used to ack the moment `dispatch` returned, but the event-job branch fire-and-forgot and the message branch swallowed a gateway refusal — so a busy/draining gateway acked the wake, the ledger row sat claimed, and the 1s-backoff redelivery was eaten as `skipped_duplicate` (wake silently lost). `adapter._dispatch` now returns an admission status from `BasePlatformAdapter`'s `_gateway_accepted` signal; the pipeline acks only accepted (legacy `None` dispatchers unchanged), and a `retry_refused` nacks the message, rolls back this delivery's rate/interval guard spend, and releases the ledger claim so the redelivery re-claims cleanly; a refusal on the final delivery is recorded as `lost` (ledger row + WARNING + term) instead of vanishing.

- **Wake bind survives nats-py >=2.16** (`hjs-246`): `subscribe_wake` now looks the durable consumer up first and, when it exists, copies the server's `deliver_subject` into the caller `ConsumerConfig` — 2.16's `subscribe_bind` requires it and the new-inbox branch runs only on first create, so every boot against pre-existing wake consumers died with `TypeError: config.deliver_subject is required` and the platform stayed down.

- **`status().last_sweep_ts`** (`hjs-plm`, partial): every metrics surface now carries the sweep loop's freshness clock — `0.0` means the loop has never completed a pass, so a fresh-but-unswept read can no longer masquerade as `attempted=0` idle. Remaining hjs-plm items (transcript truncation in the drill harness, payload-in-code drills, restart-skipped re-runnability, drill-id dedupe) are harness-side and tracked separately.

- **Agent-facing API facts landed where agents read** (`hjs-nra`): tool schemas now state the envelope size cap and `{payload}` truncation in their descriptions; CONTRIBUTING gained an Environment facts block (interpreter requirements, the nats-py 2.x `ConsumerConfig`/`metadata` naming traps, and where the caps live). These facts previously lived only in source and cost agents repeat probes every session.
- **README install: git-URL flattening note** (`hjs-mrc`): a raw git-URL install lands the full clone with the unit nested below the loader's view and the plugin silently deregisters; the README now gives the one-line flatten remedy. (Catalog pin staleness was fixed separately upstream — catalog PR NousResearch/hermes-agent#141282, merged 2026-10-19.)
- **Failed runtime re-register no longer destroys the route it was replacing** (`hjs-a7i`): `jetstream_wake` register over an existing name rolled back by deleting the prior row and tearing down nothing; a refused live bind left the working route gone from the store while its live sub could orphan. Rollback now restores the prior row and leaves the prior live sub untouched; the adapter drains a prior sub only after the new bind succeeds, and on drain failure drops the new sub instead of double-binding one durable.
- **`scripts/wake_authz_digest.py`** (`hjs-oes`): read-only wake-authz digest — effective allowlist (`JETSTREAM_ALLOWED_USERS` + `GATEWAY_ALLOWED_USERS` from the profile `.env`), every route known from on-disk state (runtime store, wake ledger, optional `--settings` for config routes), and a per-route `AUTHORIZED | DROPPED` verdict; exit 1 if any route would be silently dropped. Default-deny drops were a gateway WARNING line only; the digest makes the authz surface agent-readable without log archaeology.
## 1.2.1 (2026-11-18)

- **Event-job wakes queue instead of dropping (`hjs-wakeq`)**: a wake whose `job:` fire was
  refused because a lap is in flight (`Job is already being fired by the scheduler`) used to
  be acked as an `incomplete` warning — the event was seen by no one and the only backstop
  was the job's wall-clock schedule. Now such a refusal files a durable re-fire intent via
  the cron layer's `trigger_job` run-now marker: the scheduler drains it as ONE extra fire
  after the in-flight lap, repeats during the lap coalesce into that single extra lap, the
  transient event context rides into the drained run, and the intent survives a gateway
  restart. Gone/paused/terminal refusals still warn and do NOT queue (a stale event can't
  resurrect a job). Public API, config keys, and wire behavior unchanged; only the
  in-flight-refusal branch changes. (`fix(wake)` hjs-wakeq)

## 1.2.0 (2026-10-18)

- **Runtime wake routes (`jetstream_wake`)**: register/unregister/list DURABLE wake routes at runtime — no config edit, no gateway restart. Rows persist in the plugin data dir (`wake-routes.json`), rebind at every platform bind, and carry the full config-route gate set: `subscribe_allowed` match required (loud refusal at register), same prompt/rate rails, `rt-`-namespaced names that can't collide with config routes. Unregister is idempotent; optional `max_age_s` self-retires abandoned routes at bind; `jetstream_status` shows runtime rows with `source: "runtime"` (config rows now `source: "config"`). See CONFIG-REFERENCE "Runtime wake routes". (`feat(wake)` hjs-tr9)
- **`docs/AGENT-USAGE-GUIDE.md`**: the agent-facing listening guide — decision table over the five surfaces, subject discovery (`jetstream_status` first; jsz is aggregates-only), copy-paste recipes, the twin-trigger law (`max_age_s` self-retire + server-held durable backlog), and gotchas. (`docs` hjs-rwl)

## 1.1.0 — pilot-hardened (2026-10-18)

Six fixes from the haus-estate pilot, each reproduced, adversarially reviewed, and merged with green CI:

- **Dedupe is now subject-safe**: `Nats-Msg-Id` is salted with the subject hash, so two events on different subjects can no longer silently collide on one stream (the old unsalted path dropped the second publish). Same-subject republish dedupe unchanged. (`fix(dedupe)` e42ea6d)
- **Platform creation failures are loud**: a missing-requirements refusal now prints an install hint naming the remedy and the unit-subdir install identifier; README gained the Install section it was missing. Core monorepo discovery remains the out-of-scope remainder (evidence in `docs/pilot/hjs-c03.md`). (`fix(platform-registration)` f2c3efc)
- **Pre-restart validation**: `scripts/validate_settings.py` dry-runs the settings block through the real loader and exits nonzero naming every offending key — schema typos die before the restart gate, not after. Ships with `docs/wake-routes.schema.json`. (`feat(validate)` cbff687)
- **Receipt inspection without a nats CLI**: CONFIG-REFERENCE + `examples/nats-box-receipts.md` give a nats-box sidecar and copy-paste recipes against the plugin's real stream/consumer names. (`docs(receipts)` d096678)
- **Capabilities disclosure**: README clarifies `plugins capabilities` is the consent-gate surface; the six jetstream tools show under `hermes tools list`. (`docs(caps)` 9bdae20)
- **nats-py traps documented**: measured `get_msg`/`RawStreamMsg` signatures for the supported range, plus a flagged `ConsumerConfig.backoff` effective-floor defect (needs >=2.8 though the pin says >=2.7). (`docs(nats-py)` f1ddb67)

Public API, config keys, and wire behavior unchanged; dedupe header format changes on the wire (msg-ids become subject-salted) — a bug-compatible external publisher relying on cross-subject unsalted ids would see behavior change (none known).


## 1.0.1 — profile-scoped secret reads (2026-10-17)

Catalog admission rule 11: `${VAR}` secret expansion in plugin settings now
resolves through `agent.secret_scope.get_secret` (profile-scoped under gateway
multiplexing) instead of a bare `os.environ` read. Single-profile behavior is
unchanged; under multiplexing a profile can no longer pick up another profile's
credential. Public API, config keys, and wire behavior unchanged.

## 1.0.0 — first stable release (2026-10-17)

Promoted 0.11.0 to stable. Every gate in `docs/V1-READINESS.md` is checked except
catalog submission, an external distribution step that does not affect the plugin.

- Public API frozen: the six tools (`jetstream_watch` / `jetstream_unwatch` /
  `jetstream_list` / `jetstream_status` / `nats_publish` / `nats_fetch`), the
  `wake:` route schema, and the settings keys in `docs/CONFIG-REFERENCE.md`.
  Breaking changes now require a major version.
- Auth matrix complete: no-auth, token, nkeys/ncreds, TLS with custom CA, mTLS.
  Evidence: `tests/auth_matrix.py`, 7 modes + 4 negative refusals.
- Reliability: at-least-once wakes with an idempotent ledger, storm rails that ack
  and drop excess, every lost wake recorded (0.11.0), reconnect forensics,
  durable consumers that rebind and redeliver across node loss (cluster drill).
- Generality: zero environment assumptions, grep-gated in CI; works against stock
  single-node and 3-node JetStream; the plugin never creates or mutates streams.

## 0.11.0 — every lost wake leaves a record (2026-10-16)

The "a probe that errors must never read as clean" doctrine, applied to wakes:
nothing that loses an event stays silent anymore.

- Poison exhaustion recorded (hjs-xq5): when the final allowed delivery fails, the
  plugin logs a WARNING, writes ledger `status='lost'`, counts route `lost`, and
  `term()`s the message. The silence drill S4 now asserts the record exists.
  (A DLQ *subject* remains a documented non-goal; the record is the deliverable.)
- Crash losses found at startup (hjs-25g): claimed-never-done ledger rows past the
  reclaim window are reconciled at connect — logged once, counted as `lost`. A
  restart no longer erases the difference between "route idle" and "route lost a
  wake to the crash". Route stats rows are also seeded at bind, so an absent
  metrics row now strictly means the platform never came up.
- Reconnect forensics (hjs-2qk): unplanned disconnects log at WARNING, reconnects
  log at INFO with the down duration, and `reconnect_count` rides in every status
  surface (intentional shutdown stays quiet).
- Lifecycle tap counted (hjs-azz): emitted/dropped/published/failed per tap process,
  surfaced as `lifecycle` in the status snapshot; publish failures moved from debug
  to WARNING.

## 0.10.0 — watchability surface + first live-campaign fixes (2026-10-16)

Watchability (hjs-htk): every pipeline verdict is now counted per route —
including `failed` on dispatch exceptions, so an erroring route never reads as clean
silence. The snapshot is exposed three ways: `jetstream_status` tool (sessions),
`platforms.jetstream.metrics` in `gateway_state.json` (files/dashboard), and an
opt-in heartbeat publish (`heartbeat_s` + `heartbeat_subject`, fail-closed on the
publish allowlist) so a plain `nats watch` is a complete dead-man. No external
monitoring required — the plugin's job is to be watchable; alerting stays the
operator's.

Found and fixed by the first live campaign on a real production bus: `bus.loop` was always None (nats-py stores no `_loop`),
which had silently disabled the lifecycle tap and forced every tool call onto the
ephemeral connect path; wake sessions now authorize per-platform via
`JETSTREAM_ALLOWED_USERS` instead of default-denying to the global allowlist;
mis-guessed tool kwargs return a hint instead of a raw TypeError.

Also: silence drill (`tests/silence_drill.py`) wired into `scripts/ci.sh`; poison
exhaustion now provably loses wakes with no record (open). `nats_fetch` now resumes
after the last returned message within a process instead of replaying acked
messages (see CONFIG-REFERENCE fetch resume semantics).

## 0.9.0 — first community release candidate (2026-10-15)

MVP + all V1 gates except final catalog submission.

- Platform plugin: gateway-resident NATS JetStream connection, wake consumers
  (durable, queue-group, claim-then-ack, idempotency ledger, no-self-wake).
- Tools: `nats_publish` (allowlisted, secret-scanned, size-capped), `nats_fetch`
  (server-held pull ≤300s), `jetstream_watch` / `jetstream_unwatch` /
  `jetstream_list` (in-session subscriptions via consent-gated injection).
- Event jobs: wake route `job:` fires existing cron jobs (webhook `cron_job` semantics).
- Lifecycle tap: session/agent/subagent events mirrored to `<prefix>.<kind>` with
  privacy field-whitelists (opt-in, fail-closed).
- Auth: no-auth, token, user/pass, nkey seed, creds file, TLS, mTLS — all proven
  against scratch nats-server, negatives included (tests/auth_matrix.py).
- Generality: zero environment assumptions (CI grep-gate), never creates/mutates
  user streams, all infra values are config.

Known limits: watches are gateway-process in-memory (TTL ≤6h, cap 16); wake rate rail
sheds (ack+drop) above `rate_per_min` (hjs-632); DLQ on exhausted crash-recovery
retries not yet implemented (`max_deliver=5` + backoff).
