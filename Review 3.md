# Ephemra — mega-review

Reviewed: 2026-12-16, at commit `13bb43b`.

## Verdict

The design is sound, the code is disciplined, and the tests are unusually good.

## Scope

- **Code:** all main sources, the schema, the README, `docs/design.md`, the earlier `Review.md`, and the parts
  of Flower's `FlowEventBus` and the Vert.x 4.5.10 SQL client that Ephemra depends on.
- **Tests, run without a database:** 111 tests; the 85 non-database tests pass and the 26 database integration
  tests skip.
- **Tests, earlier run against a real database:** 25 of the 26 integration tests passed. The two-member Galera
  test was skipped (`EPHEMRA_GALERA_HOST_2` not set).
- **EPH-22** is confirmed by reading the Vert.x source, not by a run against a database.

## Scorecard

| Area | Score | Comment |
|---|---:|---|
| Concept | 9 | Session expiry and resource cleanup in one database transaction |
| Protocol design | 8.5 | Liveness comes from versions and monotonic clocks; deletes are certified writes |
| Implementation | 8.5 | Very consistent; fails closed when a Flow dies; callbacks never run under the lock |
| Correctness | 7.5 | Solid apart from EPH-22 |
| Galera suitability | 8 | The two-member membership race passed; fence vs. delete across members is untested |
| Public API | 8.5 | Small and hard to misuse; no lifecycle state or membership query API yet |
| Operations | 7.5 | Good health and abandoned-work metrics; EPH-24 makes short outages expensive |
| Scalability | 6.5 | Unchanged: every voter reads everything every tick |
| Tests | 9 | Simulations run the real Flows; database tests include the Galera race |
| Docs | 8 | Very thorough but dense, and a few statements have drifted from the code |
| Production readiness | 7 | Pilot-ready after EPH-22 and EPH-23 |

## Correctness findings

### EPH-23 (low, remainder): `sweepTimeout` isn't checked against `T` or `N`

Nothing checks `sweepTimeout` against `T` or `N`.

### EPH-25 (low): "Listeners run on Flower threads" isn't always true

`onFailed`, and any queued callbacks drained along with it, run on whichever thread completes the wrap-up
(`NodeRuntime.java:374-380`). When a loss hook's transaction finishes, that's a Vert.x event-loop thread. Either
fix the docs (`README.md:119`, `design.md:804`) or move these callbacks onto Flower's executor.

### EPH-26 (low): the stated worst-case detection latency is too low

`design.md:853` says about `N + T`. Measured from the last committed heartbeat it's closer to `N + 2T` plus tick
durations:

- a voter can first see the version up to `T` late,
- it then needs `ceil(N/T)` more reads,
- and the other voters' marks show up one read later.

With the defaults that's 14 s or more.

### EPH-27 (low): one claim about late heartbeats is incomplete

`design.md:790` says a late heartbeat "bumps the version of a live instance, or matches no row". It can also bump
an instance its owner has already given up. That restarts every voter's stall timer and keeps the dead row, and
its claims, for up to `N` longer. This only affects liveness, not safety.

## Security findings

Ephemra has no network surface of its own: everything an attacker can do goes through the database. Checked and
clean:

- **SQL injection:** every value is a bound parameter. Table names are validated against
  `[A-Za-z0-9_$]{1,64}`, with at most one `db.` qualifier, and backtick-quoted (`MySqlTables.java:148-170`). The
  voter `IN (...)` list is built only from placeholders.
- **Node ids:** `UUID.randomUUID()` (`HeartbeatFlow.java:101`) uses `SecureRandom`, so the ids passed to
  `fence()` can't be predicted.
- **Peer config JSON:** parsed with strict type checks, never throws, and is only shown, never used for decisions
  (`ConfigJson.java:227`).
- **Wall clocks:** a forged or skewed timestamp only raises an anomaly; it never triggers a delete.
- **Secrets:** none in code or logs; tests read the password from the environment.

### EPH-29 (medium): database credentials are the only access control

Nodes don't authenticate each other. Anyone who can write `ephemeral_node` or `ephemeral_node_mark` can:

- insert voting rows plus marks to reach quorum on a live node, deleting it and running its delete hook;
- keep bumping `heartbeat_version` on fake voting rows, raising the quorum so that nothing expires.

`MySqlTables.withPrefix(...)` separates groups by naming only, not by permissions. The README should say that
mutually untrusted groups need separate schemas with separate database users, and give the minimal grant:
`SELECT, INSERT, UPDATE, DELETE` on the node and mark tables only.

### EPH-30 (low): the README connects to MySQL without TLS

The `MySQLConnectOptions` example (`README.md:24`) sets no SSL mode, and README examples get copied into
production. Heartbeats and marks would then travel in cleartext, so anyone on the network path could watch
membership or tamper with it. Add `.setSslMode(SslMode.VERIFY_IDENTITY)` to the example, or a note recommending
TLS.

### EPH-31 (low): Vert.x 4.5.10 brings in Netty 4.1.111

Netty 4.1.111 is likely affected by CVE-2025-24970, a crash in `SslHandler` fixed in 4.1.118. It's only
reachable with TLS, which EPH-30 recommends. This comes from memory and wasn't checked against a CVE database.
Netty's 2025 HTTP and HTTP/2 CVEs don't reach Ephemra, which doesn't use those codecs. Upgrade to the latest
Vert.x 4.5.x.

### EPH-33 (info): the unbounded snapshot read is a resource-exhaustion vector

Every voter reads all nodes, joined with all their marks, on every tick, with no limit. Anyone who can write the
tables can grow every voter's memory and CPU use without bound. This is the scalability concern again, seen as an
attack.

## Design and usability

- **Graceful close is slow to show.** `close()` leaves the row for voters, so a clean departure takes `N + 2T` or
  more to disappear from membership. An optional owner-side self-delete would make rolling deploys behave much
  better. It would be the same version-guarded transaction, run with the delete hook.
- **Still open from the previous review:**
    - no lifecycle `state()` and no quorum diagnostics;
    - no group-level config, so voters can run different hooks;
    - no membership read API.
- **Scale is unchanged.** Every voter reads all nodes and marks every tick. Marks are written one at a time, so a
  mass failure converges slowly. Stale marks pile up. `check()` still searches a `List` (`live.contains`). This is
  fine for a few hundred nodes and 3–5 voters; the README should say so.
- **Docs are dense.** They are accurate and thorough, but hard for a newcomer to get into. A one-page "minimal
  production setup" (pool options, `minQuorum(2)`, 3 voters, which alerts to set) would help adoption a lot.

## Production readiness gaps besides the code

- **Packaging:** there's no group, version or `maven-publish`. The module can only be used as a Gradle
  subproject.
- **Schema:**
    - Migrations are ALTER statements in comments.
    - There's no schema version marker.
- **Logging and metrics:** it uses `java.util.logging` only. Heartbeat latency and per-reason loss counters
  aren't exposed.
- **Toolchain:** Error Prone 2.10.0 with `errorproneJavac` 9+181 is from 2021. The upsert uses `VALUES()`, which
  MySQL 8.0.20+ flags with a deprecation warning on every statement.
- **Repo hygiene:** `Review.md` and the 1.3 MB protocol PDF sit in the module root. Fine for now; move or drop
  them before a release.

## What's notably good

- Liveness depends only on heartbeat versions and local monotonic clocks.
- Deletes are version-guarded writes; a stale read can't cause a wrong delete.
- An instance's expiry is final; it never becomes valid again.
- A Flow that dies takes the node down cleanly instead of leaving it half-running.
- Listener callbacks are queued and never run under the lock.
- Abandoned queries are bounded per Flow.
- The simulations drive the real Flows, not a separate model.