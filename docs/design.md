# Ephemra Design

Status: **implemented** (`com.flower.ephemra`; see [Code layout](#code-layout)). Based on the handwritten
notes in `Expired nodes removal protocol.pdf`; decisions not present in the notes are collected in
[Open questions](#open-questions).

Ephemra provides ZooKeeper-style **ephemeral nodes** on top of MySQL, either a single server or a Galera
cluster. An ephemeral node exists only while its owner keeps it alive with heartbeats. When the owner stops
heartbeating, the **voting nodes** agree that the node is dead and delete it, running any logic you attach.

The point is to get session-bound liveness (membership, locks, leader election, "who is online") from a
database you already run, without operating ZooKeeper or etcd.

Ephemra is fully non-blocking. Each node runs as Flows on a [Flower](https://github.com/flower-org/flower) engine,
and talks to the database through the Vert.x reactive MySQL client; see
[Implementation on Flower](#implementation-on-flower).

## Goals

- Ephemeral nodes that disappear when their owner stops heartbeating.
- No single voter decides expiry: a **quorum** of live voting nodes must agree.
- Deleting a dead node is a single, race-free transaction; heartbeats can't revive a deleted node.
- Deleting a node can commit custom database changes atomically with it, once (e.g. an entity status change, or
  deleting your rows that reference it).
- The same protocol works on a single MySQL server and on a Galera cluster.
- No clock synchronization: liveness and deletes depend only on local monotonic clocks, never on wall clocks
  agreeing across processes or database nodes.
- Anomalies (clock skew, false expiry, inconsistent marks) are detected and reported, not silently ignored.
- Fully non-blocking: no thread ever waits on I/O or sleeps.

## Non-goals (for now)

- Hierarchical paths, sequential nodes, and watches. Callers poll or use delete hooks.
- Sub-second failure detection. Expiry takes seconds by design.
- Replacing the database's own HA. Ephemra relies on MySQL/Galera for durability and write ordering.

## Terminology

| Term | Meaning |
|------|---------|
| **Entity** | The owner identity of nodes (`EphemeralEntity`), e.g. a process or a service instance. May be long-lived ("or not so ephemeral"); only its nodes are ephemeral. Entities are the application's: Ephemra stores their id on nodes, and never creates, checks or writes them. |
| **Ephemeral node** | A node kept alive by heartbeats until it's closed (`EphemeralNode`). Every node is created the same way, and is either voting or non-voting. |
| **Instance** | One row of a node, with its own id. When an instance is lost, the node continues with a new one. |
| **Voting node** | A node that also runs an expiry sweep: it marks other nodes that stopped heartbeating, and deletes them once a quorum agrees. Each voting node has one vote; an entity may have any number of them. |
| **Live voter** | A voting node that the *observing* voting node hasn't seen stall: its version changed within the last `N` seconds, or `ceil(N / T)` reads. Each voter keeps its own view; there's no shared "live" flag or membership. |
| **Heartbeat** | An update proving a node's instance is still alive. |
| **Mark** | One voting node's vote that a node has been without a heartbeat for at least `N` seconds (`EphemeralNodeMark`). |
| **Quorum** | The number of matching marks required before a node may be deleted. |
| **Reference time** | The "precise time signal" (сигнал точного времени) that timestamps are checked against. |

## Data model

The [schema file](../src/main/resources/com/flower/ephemra/mysql/ephemra-schema.sql) defines the initial
release's three tables. Create them before starting any nodes.

```
EphemeralEntity 1 ──── * EphemeralNode
       1                      1
       │                      │
       * ── EphemeralNodeMark ─*
          (markerNodeId, markedNodeId)
```

```sql
-- Every id column is VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin, shortened to ID here: see Identifiers
CREATE TABLE ephemeral_entity (                    -- the base your entity tables extend; Ephemra never writes it
  ephemeral_entity_id ID NOT NULL PRIMARY KEY
) ENGINE = InnoDB;

CREATE TABLE ephemeral_node (
  ephemeral_node_id  ID          NOT NULL PRIMARY KEY,
  owner_entity_id    ID          NOT NULL,
  voting             BOOLEAN     NOT NULL,          -- whether the node votes
  config             TEXT CHARACTER SET utf8mb4 NULL, -- the owner's EphemraConfig as JSON, with its group policy
  heartbeat_version  BIGINT      NOT NULL,          -- incremented by every heartbeat
  last_heartbeat_at  DATETIME(3) NOT NULL,          -- UTC, owner's reference time; diagnostics only
  fence_count        BIGINT      NOT NULL DEFAULT 0, -- incremented by fenced acquisitions (see Guarantees and fencing)
  KEY idx_owner (owner_entity_id)
) ENGINE = InnoDB;

CREATE TABLE ephemeral_node_mark (
  marked_node_id    ID          NOT NULL,
  marker_node_id    ID          NOT NULL,           -- the voting node that marked it
  observed_version  BIGINT      NOT NULL,           -- heartbeat_version the marker saw stalled
  elapsed_ms        BIGINT      NOT NULL,           -- how long the marker saw it stalled
  marked_at         DATETIME(3) NOT NULL,           -- marker's reference time
  PRIMARY KEY (marked_node_id, marker_node_id),
  KEY idx_marker (marker_node_id),
  FOREIGN KEY (marked_node_id) REFERENCES ephemeral_node (ephemeral_node_id),
  FOREIGN KEY (marker_node_id) REFERENCES ephemeral_node (ephemeral_node_id)
) ENGINE = InnoDB;
```

Notes:

- Ids are client-generated (e.g. UUIDs), so nothing depends on `AUTO_INCREMENT` behaviour under Galera.
- All tables are InnoDB with primary keys, as Galera requires.
- `DATETIME(3)` in UTC avoids `TIMESTAMP` time-zone conversion and the 2038 limit.
- A node exists while its row does: there's no status column. Voting nodes delete a dead node's row (see
  [Delete](#3-delete)).
- `ephemeral_entity` has only the id. Your application creates and retires entities, and keeps their state, e.g. a
  status, in tables of its own extending it (see [Entity membership](#entity-membership)). `owner_entity_id` has no
  foreign key to it: a node of a missing owner is whatever your hooks make of it.
- A mark exists only while both its nodes, marked and marker, do: foreign keys enforce it, without cascades.
  Deleting a node deletes its marks, the ones on it and the ones by it, in the same transaction (see
  [Delete](#3-delete)). A mark upsert that races with that delete fails the foreign key check, and is skipped.
- Foreign keys from your tables to ephemeral nodes are optional. Deletion is done explicitly, with a delete hook
  for your references, so it doesn't depend on cascade behaviour.
- Table names are configurable (`MySqlTables`), so independent groups of ephemeral nodes can share a database,
  each in its own three tables. Voting nodes only see, vote on and delete nodes in their own tables. The names
  above are the defaults.
- SQL in this doc uses `:name` placeholders for readability. The implementation uses `?` placeholders with a
  Vert.x `Tuple`, and expands lists such as `:liveVoters` into one `?` per element.

### Identifiers

An id matches only itself, as Java's `String.equals` decides: `E` isn't `e`, `é` isn't `e`, and `é` written as
one code point isn't `é` written as `e` plus a combining accent. Ephemra compares ids in Java and in SQL, so both
must agree, and an entity's identity mustn't change with the server's settings.

- **Every id column is `utf8mb4_bin`**: `VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin`, set per column,
  so the database's default doesn't apply. Those defaults ignore case and accents (`utf8mb4_0900_ai_ci` on MySQL
  8, `utf8mb4_uca1400_ai_ci` on MariaDB 11): with them, `E` and `e` are one primary key, and a membership query
  for one returns the other's nodes. `utf8mb4_bin` compares code points, on MySQL and on MariaDB alike.
- **No trailing spaces**: `utf8mb4_bin` is a `PAD SPACE` collation, so `'e'` and `'e '` still compare equal.
  Ephemra rejects an `ownerEntityId` that ends in a space (U+0020; other whitespace isn't padded), so every id it
  stores compares as Java does.
- **Well-formed, 1 to 64 characters**: `VARCHAR(64)` counts Unicode characters, so does Ephemra. A lone
  surrogate is rejected: the driver would send it as `?`, and two ids could be stored the same.
- **No normalization**: Ephemra stores ids as given. If your ids come from users, normalize them, e.g. to NFC,
  before you use them; Ephemra won't treat two spellings as one.
- Instance ids are UUIDs Ephemra generates, lowercase, so they qualify.

**Your tables** that hold these ids, an entity table extending `ephemeral_entity`, a claim's `owner_node_id`, a
delete hook's references, need the same character set and collation:

- a foreign key to an Ephemra id column requires them anyway, and fails to be created without them;
- a column without a foreign key would silently match differently: a claim held by `E` would be released by the
  delete of `e`'s node, or a status written for one entity would be read for another;
- the same rules hold for the ids you insert into them: not ending in a space, well-formed, and as exact as you
  want them matched.

To verify the collation of your application's id columns, adapt the `information_schema.COLUMNS` query in
`MySqlEphemraStoreIT.everyIdColumnIsBinaryCollated` to your tables.

## Protocol

### Keeping a node alive

A node is kept alive for as long as it isn't closed, as a sequence of **instances**, each a row with a new
id. This is the same for voting and non-voting nodes:

1. **Create**: insert an instance with a new id, `heartbeat_version = 0`, in one transaction with the insert hook
   (see [Entity membership](#entity-membership)).
2. **Heartbeat** every `H` seconds, counted from when the last successful heartbeat, or the insert, was
   *sent*:

   ```sql
   UPDATE ephemeral_node
      SET heartbeat_version = heartbeat_version + 1,
          last_heartbeat_at = :now
    WHERE ephemeral_node_id = :id;
   ```

   If this updates 0 rows, there's no row with the instance's id: it's **lost** (and an anomaly, if the node
   believed itself healthy).

   The next heartbeat is due `H` after the last successful one was sent, not `H` after it completed. Every
   heartbeat then has `N - safetyMargin - H` (4 s with the defaults) before the deadline, however long the one
   before it took. Counted from completion, as before, two consecutive heartbeats of about 2 s each lost the
   instance with the defaults, though neither came near `H`: the second was sent with only 4 s less the first's
   latency left. A heartbeat due while the node was stalled, e.g. after a GC pause or a late result, is sent at
   once, and the next one `H` after it: missed heartbeats aren't caught up. Only one is in flight at a time, as a
   heartbeat is sent only once the one before it was decided.

   A heartbeat that fails, e.g. on a refused connection, or is withheld (see
   [Connections and timeouts](#connections-and-timeouts)) is retried sooner than `H` (EPH-24), so a short outage
   doesn't cost the instance. The retry delay backs off from `H / 10`, doubling up to `H`, and is at most half
   the time left to the local loss deadline, so attempts continue right up to it. It's jittered down by up to
   half, so nodes that failed together don't retry together, and never less than `H / 20`, so there's no tight
   loop near the deadline: at most one attempt per `H / 20`. With the defaults, an outage whose heartbeats fail
   at once, on a node scheduled on time, sees 8 to 13 attempts in a whole deadline's worth; failures that take
   longer, or late scheduling, mean fewer. A successful heartbeat goes back to `H`, counted from its send. Retries
   don't move the deadline; only a successful heartbeat does, from when it was sent. A heartbeat that hangs is abandoned after at most `H`, and
   retried at once. An abandoned heartbeat that later updates the row still counts as a success, from when it was
   sent, if the instance is still current and its deadline hasn't passed when the result is handled: expiry and loss
   stay final.
3. **Local loss deadline**: if no heartbeat completes for `N - safetyMargin` seconds, measured on the node's
   monotonic clock from when it *sent* its last successful heartbeat, the instance is lost, even if the
   database is unreachable. Voting nodes can't start measuring before that heartbeat committed, so this keeps
   a node from relying on an instance that voters may already have deleted.

   The deadline is authoritative; a wait's timeout only wakes the node up. A result can be handled late, e.g.
   after a GC pause, so the deadline is checked again when an insert or a heartbeat result is handled, before a
   heartbeat is sent, and before the node votes. An insert handled past the deadline counts as a failed attempt,
   even if it succeeded. A successful heartbeat moves the deadline to count from when it was sent, but only if
   the deadline it renews hasn't passed yet: **expiry is final**. Once anyone has seen the instance expired,
   including through `isCurrent` or `currentNodeId`, it never becomes valid again, so the local validity signal
   only ever goes from valid to expired.
4. **Lost means gone**: on any loss, the node's listener is told (`EphemeralNodeListener.onLost`), and stops
   acting on anything the node represented (lock, leadership, membership). The node waits for that wrap-up,
   and then starts again at step 1 with a **new** instance. A lost instance is never revived, since voters may
   already have deleted it. A failed wrap-up (its future completing exceptionally) is logged, and counts as
   done.

   Past `wrapUpTimeout`, `wrapUpTimeoutPolicy` decides:

   | Policy | Behaviour | Trade-off |
   |--------|-----------|-----------|
   | `KEEP_WAITING` (default) | Keeps waiting, warning every `wrapUpTimeout`; the new instance comes only after the wrap-up | The old and new instances' logic never overlap; a wrap-up that never completes keeps the node from coming back, and `close()` waits for it |
   | `CONTINUE` | Establishes the new instance anyway, with a warning | The node always comes back; the old wrap-up may still run while the new instance's logic starts |

   Either way, scope wrap-up work to the lost instance's id, so it can't touch what the next instance does: e.g.
   release only claims owned by that id.
5. **Failed attempts**: if creating an instance fails, or doesn't complete within `N - safetyMargin`, it's
   lost too. It may still have been inserted, in which case voters delete it. The node retries with a new
   instance after `H`, doubling up to `N`, until it succeeds or the node is closed.

Only closing ends this. For each instance the listener sees `onEstablished`, then `onLost`, in that order;
failed attempts are reported separately (`onAttemptFailed`), so permanent errors such as a missing table are
visible.

Liveness is tracked by `heartbeat_version`, not by comparing wall-clock timestamps. `last_heartbeat_at` is kept
for diagnostics and anomaly detection.

### Voting nodes

A voting node is kept alive like any other node, and also runs an **expiry sweep** while an instance is
established, voting as that instance:

- **One node, one vote**: voters are identified by node (instance) id, not by entity. An entity can run any
  number of voting nodes, and each counts.
- **Liveness is local**: each voting node decides which other voting nodes are live by watching them in its own
  stall map (see [Mark](#1-mark)). A voter is live in that view while its row exists and it isn't stalled: its
  version changed within the last `N` seconds, or within the last `ceil(N / T)` reads. A voter seen for the first time
  counts as live until it stalls. A voter always counts itself as live, within its own loss deadline.
- **Dead voters are voted out** like any node: marked and deleted by the live voters.
- **Instance loss**: when a voting node's instance is lost, or its loss deadline passes, or the node is closing,
  its sweep stops marking and deleting, because the others soon count it as dead. It clears its stall map, and
  resumes as the new instance once one is established. Each tick checks this when choosing its next step, and the
  mark and delete steps check again right before sending their query: a step can run well after it was chosen,
  e.g. after a freeze. That narrows the window to the moment between the last check and the query's submission,
  but doesn't close it: the loss can still happen in between, since submission isn't atomic with it.
- **Sent isn't recalled**: a mark or delete sent just before the loss, or in that window, can still complete after
  it; Ephemra can't stop a query in flight. That's safe. Every vote a delete counts is a mark in the database, at
  the node's current version, by a voter that saw the node stall for `N` and that the initiating voter sees as
  live, and a mark exists only while its voter's row does. The initiating voter's vote counts only through its own
  mark, like any other; and its marks already count in the other voters' checks for as long as they still see it as
  live, which they do for a while after its loss, until it has stalled for `N` in their view. And whoever sends a
  delete, it commits only if the node hasn't heartbeated since. So the delete doesn't check its initiating voter in the database; to
  be certified on Galera, such a check would have to write the voter's row, conflicting with its own heartbeats.
- **No voting nodes, no deletes**: non-voting nodes only keep themselves alive. If no voting node runs, stalled
  nodes stay until one does.
- **Live isn't voting**: a voter is live by its heartbeats, but votes only if its sweep works. One whose sweep
  fails still counts in the others' quorum; see [Monitoring voting capacity](#monitoring-voting-capacity).

### Expiry sweep

Every voting node runs the following on every tick (interval `T`). This is the protocol from the notes.

#### 1. Mark

Mark ephemeral nodes that have gone `N` seconds without activity, or longer if a node's own
[group policy](#group-policy) keeps it valid longer.

- Read, in one statement and so from one snapshot, `(ephemeral_node_id, owner_entity_id, voting,
  heartbeat_version)` of all nodes, left-joined to their marks: all marks, since a mark always has its node.
  Every node but the voter itself is observed, whoever owns it.
- Keep an in-memory map `node → (version, firstSeenMonotonic)`. When the version changes, reset the entry.
- If a node's version has stayed the same for `elapsed ≥ X` on the voter's **monotonic** clock, **and** through
  at least `ceil(X / T)` further reads, upsert a mark `(node, self, observed_version = version, elapsed_ms,
  marked_at)`. Reads are a tick apart in real time, so a jump of the voter's monotonic clock alone can't fake a
  stall. Normally both hold at the same time; slow ticks only delay marking.

  `X` is `N` for a node with the voter's own policy. For a node whose policy keeps it valid for longer, it's
  the least threshold that still covers that validity; see [Group policy](#group-policy).

  This assumes the scheduler spaces reads by `T`. The scheduler runs on the same monotonic clock, so if it jumps,
  a pending tick fires early, once: the real observation can then fall short of `N` by up to about `T`. The
  margin must cover that and clock drift (below), so construction fails unless `T + N / 1000 ≤ safetyMargin`
  (the defaults are 2 s and 3 s): an owner still gives its instance up first. `N / 1000`, rounded up, is the
  drift allowed between two nodes' monotonic clocks over `N`.

  **Clock requirement**: nodes' monotonic clocks must run within 1000 ppm of each other. Ephemra can't check
  this, and not every clock discipline ensures it: Linux monotonic clocks follow NTP frequency adjustments, and
  chrony, for one, slews a clock by up to 83,333 ppm by default (its `maxslewrate`). Configure clock
  discipline so that it stays within the bound, e.g. by lowering `maxslewrate`, or widen `safetyMargin` for the
  drift your environment can have.

The same stall map gives the voter its view of which voting nodes are live (see [Voting nodes](#voting-nodes)).

Elapsed time is measured locally, so wall-clock skew between voters and database servers doesn't affect the
decision. A voter's new instance starts with an empty map and measures again, which can only delay deletes.

#### 2. Check

A node is deleted only if **a quorum agrees**: at least `Q` marks exist whose `observed_version` equals the
node's **current** `heartbeat_version`, from markers that the checking voter sees as live, excluding the node
itself. A heartbeat bumps the version, which invalidates all older marks automatically.

The timestamps are checked against the reference time too, as seen by the checking voter's clock, but they're
only **reported**, never block a delete:

- `last_heartbeat_at` and every counted mark's `marked_at` should not be ahead of the reference time by more
  than `timestampTolerance`;
- every counted mark's `marked_at` should be no earlier than `last_heartbeat_at + elapsed_ms`, within
  `timestampTolerance`: a marker that claims a longer stall than the timestamps allow has a skewed clock, or
  measures wrong.

Wall clocks never decide whether a node is deleted, so Ephemra doesn't need them synchronized. A skewed clock
can't keep a dead node alive: blocking on these timestamps would, for good, since a dead node's
`last_heartbeat_at` and its marks never change again. The protocol relies only on local monotonic clocks running
at about the same rate: their drift over `N`, together with a tick that fires early (see [Mark](#1-mark)),
must stay within `safetyMargin`.

**Quorum**: a majority of the voting nodes the checking voter currently sees as live, itself included and the
node being checked excluded, but never below `minQuorum`, the voter's or the node's, whichever is higher:

```
L = |live voters in this voter's view, minus the node being checked|
Q = max(minQuorum, node's minQuorum, floor(L / 2) + 1)
```

If `Q > L`, the node can't be deleted from this voter's view.

Because liveness is a local view, voters that die drop out of `L` once they stop updating for `N`. After a
mass failure the survivors can still reach quorum and vote the dead ones out.

**This is not a conventional distributed quorum.** It's an adaptive majority of the voters that the *deleting
voter* sees as live:

- There's no shared membership view: different voters' live sets, and so their quorums, need not intersect.
- A voter that wrongly sees the others as stalled (a bug, or its clock misbehaving beyond what the read count
  above catches) shrinks its own `L`. With `minQuorum = 1`, it can then delete nodes alone, while the other
  voters are in fact alive.
- Votes count per voting node, not per process: an entity running several voting nodes has several votes.

`minQuorum` sets how many voters must agree, however small the live set gets:

| `minQuorum` | Use | Trade-off |
|-------------|-----|-----------|
| 1 (default) | Simple deployments; membership cleanup, where availability matters most | A single erroneous voter can delete nodes |
| 2 or more | **Recommended in production**, especially for locks and leadership | Deletes stop when fewer than `minQuorum` voters survive |

With `minQuorum(2)` or more, run the voting nodes in independent processes, preferably in separate failure
domains: two voting nodes in one process fail together, and agree with each other on any error the process
makes. The default stays 1 so that a lone surviving voter can always clean up.

#### 3. Delete

Delete each node that passed Check, in a transaction of its own, combined with the logic of the delete hook that
frees its resources. The node is locked only if it's still at the version the marks are for, with a quorum of
marks from voters the checking voter sees as live (`:liveVoters`, excluding the node itself), so the delete can't
race with heartbeats or with other voters:

```sql
SELECT n.ephemeral_node_id FROM ephemeral_node n
 WHERE n.ephemeral_node_id = :id
   AND n.heartbeat_version = :observedVersion
   AND (SELECT COUNT(*) FROM ephemeral_node_mark m
         WHERE m.marked_node_id = n.ephemeral_node_id
           AND m.observed_version = :observedVersion
           AND m.marker_node_id IN (:liveVoters)) >= :quorum
   FOR UPDATE;
-- if it matched: the delete hook (see Delete hooks), then
DELETE FROM ephemeral_node_mark WHERE marked_node_id = :id OR marker_node_id = :id;
DELETE FROM ephemeral_node WHERE ephemeral_node_id = :id;
```

- Exactly one voter's delete commits. The **delete hook runs in the same transaction**, so its changes (e.g.
  setting your owner entity's `status`, deleting your rows that reference the node) commit atomically with the
  delete, at most once per node instance. The hook itself may run more than once; see [Delete hooks](#delete-hooks).
- Everyone else matches no row (the node is gone, or it heartbeated) or gets a Galera certification conflict
  (see below), and moves on.
- A heartbeat either commits first, changing the version so the delete matches nothing, or waits for the
  delete's lock and then matches no row. A deleted node can't be revived.
- A node that can't be deleted (a conflict, or a failing hook) doesn't stop the others, and is tried again on a
  later tick. A node that no longer qualifies rolls the transaction back. A conflict reported by the hook's own
  statements counts as a conflict too.

Hooks must be short. Long-running work should be queued from the hook, not executed inside the transaction.

Marks whose `observed_version` no longer matches their node's version are stale. They are ignored by Check, and
aren't deleted separately: there's at most one per marked node and marker, the marker's next mark on that node
replaces it, and it's deleted with either of its nodes.

### Group policy

Some settings only decide what a node does; others decide how other voters may expire its instances. The
latter are its **group policy** (`EphemraConfig.policy()`, a `NodePolicy`):

| Group policy | Why others need it |
|--------------|--------------------|
| `expiryThreshold`, `safetyMargin` | The instance is valid until `L = N - safetyMargin` after its last successful heartbeat: no voter may delete it earlier |
| `minQuorum` | How many voters must agree to delete it, at least |
| `deleteHookVersion` | The cleanup contract the deleting voter's delete hook must fulfil; see [Delete hook versions](#delete-hook-versions) |

The rest is local: `heartbeatInterval` (checked against the node's own `L`), `tickInterval` (it bounds the
voter's own observation, below), `timestampTolerance`, `wrapUpTimeout`, `wrapUpTimeoutPolicy`, `sweepTimeout`,
`maxAbandonedOperations`, `acceptsDeleteHookVersions`, and the pools.

Each instance's row stores its owner's config, group policy included (`ephemeral_node.config`). An instance's
policy never changes, and voters read it in the same snapshot they decide from, so **each voter judges each
node by the node's own policy**:

- **Observation.** With the voter's `N` and `T`, and the node's `L`, a node is stalled after

  ```
  X = max(N, ceil((L + T) * 1000 / 999))
  ```

  on the voter's clock, through `ceil(X / T)` further reads. One tick may fire early, and the clocks may drift
  apart by `X / 1000` (see [Mark](#1-mark)), so the real observation is at least `X - T - X / 1000 ≥ L`: the
  owner gave the instance up first. With one policy everywhere, `X = N` (because `T + N / 1000 ≤ safetyMargin`),
  so nothing changes. `X` is computed without overflow, rounding up; one that doesn't fit is never reached. A
  voting node counts as live by the same rule, so its longer validity also keeps it in the quorum longer.
- **Quorum.** At least the node's `minQuorum` too (see [Check](#2-check)).
- **Cleanup.** A voter deletes the node only if it accepts the node's delete hook version. It marks the node
  either way: a mark is evidence of the stall, which voters that do accept the version can count.

This is enforced where the decision is made, not when nodes join. A check at admission can't be made sound:
nodes of earlier versions skip it, concurrent admissions would need a group row that every insert writes, and a
dead row's old policy would block new nodes until deleted. Here, the deleting voter's own observation covers
the node's validity whoever joined when. The other marks only guard against a faulty voter.

A voter reports a node whose policy differs from its own once, as `POLICY_MISMATCH`, when it first reads it: at
least `X` before it could delete the node. That's expected during a policy change, and worth checking
otherwise. `lastSeenConfigs()` shows every node's config.

Detection latency for such a node is as for any other (see [Configuration](#configuration)), with `X` in place of
`N`.

#### Unknown policies

A voter that can't read a node's policy can't tell when the node stops being valid, so it **never marks or
deletes it**:

| Stored policy | Behaviour |
|---------------|-----------|
| The current format | Applied |
| No `policyFormat` and neither delete hook version field | Voters apply the policy fields and treat the delete hook as unversioned |
| No stored config (`config IS NULL`) | `UNKNOWN_POLICY` (`MISSING`), withheld |
| Corrupt, or a policy field missing, of the wrong type or out of range; or a delete hook version field without `policyFormat`, which mustn't be read as the older, unversioned format | `UNKNOWN_POLICY` (`MALFORMED`), withheld |
| A `policyFormat` this version doesn't know | `UNKNOWN_POLICY` (`UNSUPPORTED`), withheld |

A voting node with an unknown policy never stalls in a voter's view, so it always counts as live: it can't
shrink a quorum, only keep it larger. Its marks count like any live voter's: timing doesn't depend on them.

#### Delete hook versions

`deleteHookVersion` names the cleanup contract a node's instances require of the voter that deletes them, and
that its own `StoreDeleteHook` fulfils when it votes. It's opaque, compared exactly: at most 64 ASCII letters,
digits, `.`, `_` and `-`, e.g. `claims-v2`.

- ASCII only, so a version is stored exactly in any character set, and a voter compares what the owner required
  (EPH-36). A Unicode version could change on its way in: under a latin1 default `vЖ` is stored as `v?`, and the
  driver sends a lone surrogate as `?`, so a voter accepting `v?` would delete it. The `config` column is
  `utf8mb4` as well, whatever the database's default.
- A voter accepts at most 64 further versions, so a stored config always fits its `TEXT` column (EPH-37): one cut
  short would be unreadable, and its node never deleted.

- A voter deletes a node only if the node's version is its own, or one of its `acceptsDeleteHookVersions`.
- Acceptance is one way: a `v2` voter accepting `v1` deletes `v1` nodes, but a `v1` voter still doesn't delete
  `v2` nodes. Versions are matched exactly: there are no patterns. Acceptance is local, and isn't part of the
  group policy.
- A voting node whose delete hook is the default `StoreDeleteHook.none()` can't have a version or accept a
  non-empty one: construction fails, so a node that left its hook out can't claim a cleanup contract.
- The empty version, the default, is unversioned: any unversioned voter may delete the node, including one that
  left its hook out. Use it only where that's acceptable, or before versions were introduced.

To change the contract, e.g. from `v1` to `v2`:

1. Upgrade the voters to a hook that handles both, with `deleteHookVersion("v2")` and
   `acceptsDeleteHookVersions(Set.of("v1"))`. The hook tells them apart by `DeletedNode.deleteHookVersion()`,
   the version the deleted node requires. Keep at least one such voter running from then on.
2. Move the other nodes to `v2`.
3. Once no `v1` row remains, drop `v1` from `acceptsDeleteHookVersions`.

## Anomaly reporting

The notes list three anomalies. Each is reported through a callback and logged; none is silently corrected.

| Anomaly | `Anomaly.Type` | Detected by | Likely cause |
|---------|----------------|-------------|--------------|
| A timestamp is in the future relative to the reference time by more than ±30 s | `FUTURE_TIMESTAMP` | Any voter reading `last_heartbeat_at` or `marked_at` | Clock skew on the node or marker |
| A mark doesn't match the reference time signal for delete/expire | `MARK_TIME_MISMATCH` | Check step | Marker clock skew or a buggy/stalled marker |
| "Someone marked me expired, but I'm OK" | `MARKED_WHILE_HEALTHY` | A voting node: marks exist at its own current version while it heartbeats fine | A slow or faulty marker |
| ... and its heartbeat matches no row | `EXPIRED_WHILE_HEALTHY` | Any node: heartbeat updates 0 rows before its local loss deadline | False expiry: monotonic clock drift, a voter bug, or someone else deleting rows |
| A node's group policy differs from the voter's | `POLICY_MISMATCH` | A voter, on first reading the node | A policy change in progress, or a misconfigured node; see [Group policy](#group-policy) |
| A node's group policy can't be read | `UNKNOWN_POLICY` | A voter, on first reading the node; it never marks or deletes the node | Missing config, an unsupported format or a corrupt row; see [Unknown policies](#unknown-policies) |

`Anomaly.suspectNodeId` names the node whose clock or behaviour is suspect. Each anomaly is reported once per
node, anomaly type and suspect, not on every tick.

## Monitoring voting capacity

A voter's liveness and its vote come from different paths. Heartbeats keep it live, and so counted in every
voter's quorum; only its sweep (reads, marks, deletes) contributes votes. A voter can heartbeat fine while its
sweep fails: its snapshot reads fail at once (permissions, a query error, withheld operations) or hang. With `V`
live voters and `Q` a majority of them, cleanup stops once more than `V - Q` of them can't vote, while every
node's handle looks healthy. For example, with 3 voters, 2 whose sweeps fail leave the third one vote short.

Ephemra doesn't drop such voters from the quorum, or lower it: a transient error would then let fewer voters
delete, the very thing the quorum guards against. Instead it makes degraded voting observable, for alerting.
`EphemeralNode.sweepHealth()` returns a `SweepHealth`:

| Field | Meaning |
|-------|---------|
| `votingNow` | The sweep's lifecycle state: an instance is established, and the sweep ticks as it. It stays true while the sweep's operations fail, and briefly after the local deadline passes, until the loss is handled: not proof that the node can vote |
| `sinceLastSnapshot` | Time since the last successful snapshot read |
| `sinceLastCompletedTick` | Time since the last completed tick: one that read a snapshot as a voter, within its deadline, and in which no mark or delete failed, timed out or was withheld |
| `consecutiveFailedTicks` | Ticks since then that didn't complete |
| `failedReads` | Reads that failed, timed out or were withheld |
| `marksWritten`, `marksNotWritten`, `failedMarks` | Mark outcomes; not written is normal (a conflict, or the node is gone) |
| `deletes`, `deletesNotCommitted`, `failedDeletes` | Delete outcomes; not committed is normal (the node heartbeated, another voter deleted it, the quorum isn't met) |

Ages count from the node's start until the first snapshot or completed tick; counts are since the node's start.
A voter that hasn't completed a tick for `N` logs a warning once ("voting capacity may be degraded"), and logs
again when it completes one. A tick that doesn't complete may still have written some marks or deletes, so the
warning says the voter may be degraded, not that it doesn't vote.

Alert on sustained loss of voting capacity: e.g. when a voting node's `sinceLastCompletedTick` stays above a few
`N`, or when fewer than `Q` of the voting nodes complete ticks. A single failed tick is normal; the next one
retries.

## Observers

`SweepHealth` and the `AbandonedOperations` counts are polled state, for gauges. For counters and histograms, a
node reports events to an `EphemraObserver`, set with `NodeBuilder.observer(...)`:

| Event | When |
|-------|------|
| `onEstablishAttempt` | Each attempt to establish an instance: established, failed, withheld, timed out, processed late, or closed first |
| `onEstablished`, `onLost` | An instance's lifecycle, in that order; the loss says how long since the last successful heartbeat was sent |
| `onHeartbeat` | Each heartbeat attempt's decision, with its scheduling delay, its latency, and the time left before the local loss deadline that stood when it was sent, at send and at the decision |
| `onAbandonedHeartbeatCompleted` | How an abandoned heartbeat's query finally ended, whether it updated the node's row (`matched`), whether that renewed the instance (`renewed`), and whether it was past the deadline |
| `onHeartbeatWithheld` | A heartbeat not sent: too many abandoned ones outstanding. Not an attempt |
| `onSweepTick` | Each tick of a voter, completed or cut short by a loss or close, with its snapshot latency, its marks and deletes, and its earliest warning: the nodes whose version it has seen unchanged for longer than `H + T` |
| `onMembershipChange` | What a voter saw happen to other nodes: appeared, marked, deleted by it, disappeared |
| `onAnomaly` | As `onAnomaly` reports them |

Count heartbeat attempts from `onHeartbeat` alone. Observers are called synchronously and must be quick; one that
throws is logged at most once a minute per method and changes nothing. Without one, the node builds no event.

`MySqlEphemraStore` also takes an `EphemraStoreObserver`: each heartbeat, snapshot read and mark write, with the
wait for a connection apart from the statement. It's what tells a pool short of connections from a slow database:
a heartbeat whose checkout grows while its query stays fast is waiting for the pool. Its transactions (inserts,
deletes, loss hooks) report to a `TransactionObserver` instead.

## Delete hooks

When voting nodes delete a node they judged dead, Ephemra can run your logic. Typical cases are an entity status
change, such as marking an entity `OFFLINE` when its last node is deleted, and deleting the rows of your tables
that reference the node, which differ per application. Delete hooks:

- are set on voting nodes, and run in the transaction that deletes the node, on a voter deleting it, before
  the node's row is deleted, so references can be deleted first, also under foreign keys without
  `ON DELETE CASCADE`; a voter only deletes nodes whose delete hook version it accepts (see
  [Delete hook versions](#delete-hook-versions));
- receive the transaction's `SqlConnection` and the node being deleted (`DeletedNode`), with its owner entity;
- may read and write other tables in the same database, asynchronously, through that connection;
- return a future and must never block (see [Callbacks](#callbacks)).

```java
CompletableFuture<Void> onDelete(SqlConnection tx, DeletedNode node);
```

The hook may be invoked multiple times for one node. Its transactional database changes commit atomically with
the node's deletion, at most once per node instance: a hook's changes never commit for a node that wasn't deleted,
nor twice. But the hook can run in transactions that don't commit:

- on Galera, voters on different members can each lock their copy of the node's row and run the hook; certification
  commits one and rolls the others back (see [Galera cluster](#galera-cluster));
- anywhere, the transaction can fail after the hook ran: the hook's own future, the node's delete (e.g. a foreign key
  from a row the hook didn't delete), a conflict, or the commit. It rolls back, the node stays, and a later tick runs
  the hook again; other nodes are still deleted.

So anything a hook does outside its transaction, e.g. calling another service, may happen more than once, or for a
delete that never committed. Use a transactional outbox for such side effects:

```
delete transaction:
  release the node's claims
  insert an outbox event, e.g. (node id, NODE_DELETED)
  -- Ephemra deletes the node's marks and row
commit
then: deliver outbox events independently, deduplicated by node id
```

References can also be removed with `ON DELETE CASCADE` foreign keys, without a hook.

A deleted node doesn't mean its entity is gone. A node gives an instance up locally before voters delete it and
starts anew, and the entity may own other nodes, so it may already have another node. A hook that changes an
entity's status should check that within the transaction, e.g. `UPDATE worker SET status = 'OFFLINE'
WHERE ephemeral_entity_id = ? AND NOT EXISTS (SELECT 1 FROM ephemeral_node WHERE owner_entity_id = ? AND
ephemeral_node_id <> ?)`, passing the deleted node's id last: its row still exists while the hook runs. That check
is sound only if every membership change writes one row of the entity's first; see
[Entity membership](#entity-membership).

## Entity membership

An entity's membership is its set of node rows. Ephemra keeps nothing else about entities: they're the
application's, which creates and retires them, extending `ephemeral_entity` with tables of its own, e.g.
`worker (ephemeral_entity_id PRIMARY KEY REFERENCES ephemeral_entity, status, membership_version)`. Ephemra never
writes them, so a retired entity isn't recreated by a node still configured with its id, and an application
without entity state needs no entity rows at all, and pays for no entity writes.

Derive membership from the node rows when you can, e.g. an entity is online while `EXISTS (SELECT 1 FROM
ephemeral_node WHERE owner_entity_id = ?)`: that can't go stale.

A stored status derived from them, like `ONLINE` / `OFFLINE`, must change in the same transactions as the
membership, and those transactions must conflict with each other. Checking for a sibling alone doesn't make them
conflict. When A and B are an entity's last two nodes, each delete hook can see the other's row, on its own Galera
member, and skip the status update. The two transactions then write disjoint rows, so certification lets both
commit, and the entity stays `ONLINE` with no node: write skew. A replacement's insert racing the last delete is
the same. On a single server, row locks happen to serialize these reads, but Galera's certification only compares
written rows.

So the insert and delete hooks both write the same row of the application's, in the node's transaction:

| Change | Transaction |
|--------|-------------|
| Insert | the node row, then the **insert hook**: `UPDATE worker SET status = 'ONLINE', membership_version = membership_version + 1 WHERE ephemeral_entity_id = ?` |
| Delete | the node's lock, then the **delete hook**: `UPDATE worker SET membership_version = membership_version + 1 WHERE ephemeral_entity_id = ?` first, then the status `UPDATE ... NOT EXISTS` above; then the marks and the node row |

The version always changes, so every such transaction has the entity's row in its write-set. Concurrent changes of
one entity are serialized: on one server, the second waits for the first's row lock; on Galera, certification
lets one commit and aborts the other (`ER_LOCK_DEADLOCK`, 1213). The loser is retried as a whole: a delete on the
voter's next tick, an insert as the node's next attempt.

The delete transaction's snapshot is taken by Ephemra's lock query, before the hook. So the delete hook checks for
siblings with a locking read, the `UPDATE ... NOT EXISTS`, after its write: on one server, that sees the change it
waited for; a plain `SELECT` would read the older snapshot. With MariaDB's `innodb_snapshot_isolation`, the write
itself fails with `ER_CHECKREAD` (1020) if a concurrent change committed since the snapshot, and the delete is
retried the same way. Ephemra treats either error as a conflict also when the hook's statements report it.

What a missing owner means is the application's to decide: the README's insert hook fails, so a retired entity's
node is never established, and its delete hook updates nothing, so a dead node is still deleted.

```java
.storeInsertHook((tx, inserted) -> setOnlineOrFail(tx, inserted.ownerEntityId()))  // the insert's UPDATE above
.storeDeleteHook((tx, deleted) -> bumpThenSetOfflineIfNoOtherNode(tx, deleted))    // the delete's UPDATEs above
```

Don't set the status anywhere else, e.g. in `onEstablished`, which isn't in the insert's transaction. The insert
hook runs when the row is inserted, not when the instance is established: an insert handled after the local
deadline is never established, but its row exists until voters delete it, running the delete hook. Nodes of one
store should use matching hooks. The README shows both hooks in full.

The cost: on Galera, concurrent inserts and deletes of nodes of one entity conflict, and all but one are retried.
Changes of different entities, heartbeats, and applications that keep no entity state, don't write entity rows.

## Loss hooks

A loss hook runs on the node that lost an instance, whatever the `LossReason`, e.g. to release rows tied to the
instance. It runs in a transaction Ephemra opens for it, committed when its future completes:

```java
CompletableFuture<Void> onLost(SqlConnection tx, LostNode node);
```

`LostNode` names the instance, its owner entity, whether the node votes, and the `LossReason`. Ephemra tells
the listener and runs the loss hook together, and waits for both before establishing a new instance. A failed
hook rolls its transaction back, and is logged, not retried; a hook taking longer than `wrapUpTimeout` fails.

A loss hook is best effort. An instance is often lost because the database is unreachable (`ABANDON`), and then
the hook fails or times out. Cleanup that must happen belongs in a delete hook, which voting nodes run when they
delete the instance's row.

## Guarantees and fencing

What Ephemra guarantees:

- A node's row is deleted only with a quorum of marks at its current version, from the voters the deleting
  voter sees as live (see [Quorum](#2-check): an adaptive majority, at least `minQuorum`), at most once. Its delete
  hook's changes commit atomically with the delete, so at most once per node instance; the hook itself may be
  invoked more than once (see [Delete hooks](#delete-hooks)).
- A node gives an instance up locally, at its loss deadline, before any voting node can delete it, as long as
  the node's process keeps running. `safetyMargin` covers the voters' clock drift and a sweep tick that fires
  early after a clock jump (see [Mark](#1-mark)). This holds even when nodes have different policies.
  Each voter accounts for the target's own validity period and never deletes a node whose policy it can't
  read (see [Group policy](#group-policy)).
- A heartbeat can't revive a deleted instance, and Ephemra never reports an instance established past its
  deadline.

What it can't guarantee on its own is mutual exclusion: **at most one process acting as the owner of a lock or
of leadership**. A process can be paused at any time, by a long GC pause or a frozen VM. After resuming, its
application threads may act before its `HeartbeatFlow` reports the loss. Meanwhile, voting nodes may have
deleted its instance, and another process may hold the lock. No local check closes that window. Instead:

- **Check locally, right before acting**: `EphemeralNode.isCurrent(nodeId)` is false once the instance's local
  deadline has passed, even before the loss is reported, and `remainingValidity()` tells how long is left. This
  narrows the window, but the process may still be paused right after the check. `established()` is an event,
  not a validity check: it completes with an instance within its deadline, which may expire right after.
- **Fence the resource**: make every protected operation conditional on still holding it, where the resource
  is. Ephemra doesn't implement locks or leader election; it provides the pieces to fence them.

For resources in the same database, claim rows fence reliably:

```sql
CREATE TABLE resource_claim (
  resource_id    VARCHAR(64) NOT NULL PRIMARY KEY,
  -- An ephemeral node's instance id, or NULL if free; collated as Ephemra's ids (see Identifiers)
  owner_node_id  VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
  generation     BIGINT      NOT NULL,              -- incremented by every takeover: a fencing token
  use_count      BIGINT      NOT NULL DEFAULT 0     -- changed by every protected operation
) ENGINE = InnoDB;

-- Acquire, as instance :me, in one transaction: fence the instance first (MySqlEphemraStore.fence);
-- both must update 1 row, else roll back. Acquired only once the transaction commits
UPDATE ephemeral_node SET fence_count = fence_count + 1 WHERE ephemeral_node_id = :me;
UPDATE resource_claim SET owner_node_id = :me, generation = generation + 1
 WHERE resource_id = :id AND owner_node_id IS NULL;

-- In the transaction of every protected operation: must update 1 row, else roll back. Done only once it
-- commits
UPDATE resource_claim SET use_count = use_count + 1
 WHERE resource_id = :id AND owner_node_id = :me AND generation = :generation;

-- In the delete hook, for the deleted instance :deleted
UPDATE resource_claim SET owner_node_id = NULL WHERE owner_node_id = :deleted;
```

**Acquisition** is fenced on the instance itself. Without that, a process paused before acquiring could
resume after its instance was deleted and its claims released, and claim a free resource with the deleted id:
nothing would ever release it again. The fence and the delete both write the node row.
The fence increments `fence_count` so it leaves `heartbeat_version` unchanged for the delete's version check.
A fence that finds no row requires a rollback. On Galera a concurrent heartbeat can also conflict with the
fence. After a confirmed conflict, retry the entire acquisition.

**Act only after the commit.** On a single server the fence locks the node row until the transaction ends.
On Galera a delete on another member can commit while the acquisition transaction is open. Even if every
statement succeeded, the acquisition can still lose at commit. If the acquisition commits first, a competing
delete may have to retry before its hook can release the claim.

A confirmed rollback means the transaction had no effect. A connection loss during commit can leave the
outcome unknown. Before acting on an acquisition, verify the expected owner and generation in an up-to-date
read: on Galera, a causal one (`SET SESSION wsrep_sync_wait = 1` for that read), since a member may not have
applied the commit yet. For a protected operation, verify its own outcome before acting or retrying, for example by checking
a unique operation ID recorded in the same transaction. The claim alone cannot establish that outcome.

**Use** is fenced on the claim. An old owner's operation and the release by the delete hook both write the same
claim row: its lock, or certification, lets only one of them commit. The protected update must change the row,
as `use_count` does: on Galera, an update that changes nothing isn't certified.

The delete hook guarantees a dead owner's claims are freed. Freeing them on loss too, in `onLost` or a loss
hook, frees them sooner, but only as a best effort.

For external resources, pass the `generation` along as a fencing token, so the external system can reject
operations from older generations. Instance ids are random UUIDs, not ordered: they identify an owner, but
can't serve as tokens.

## Single server vs Galera

Ephemra supports one standalone server (MySQL, MariaDB or Percona Server for MySQL) or one Galera cluster
(including MariaDB Galera Cluster and Percona XtraDB Cluster).
All nodes in a group must use the same database and rely on it to preserve acknowledged commits
across recovery and failover.

**Asynchronous replication.** Keep asynchronous replicas out of Ephemra's read and write paths, including
after failover. Suppose a voter commits a node deletion and its hook releases a claim. The server
acknowledges the commit, then fails before the replica receives it. Promoting that replica brings back
both the node and the claim. Ephemra's version checks and quorum cannot recover the missing transaction.

Galera can also serve a stale read while a member applies writes. Within the primary component, conflicting
writes still undergo certification against the cluster's shared transaction order. A promoted asynchronous
replica can instead accept writes without ever receiving the missing commit.

### Standalone server

- One clock and one serialization point. The conditional update is trivially race-free.
- The server is a single point of failure. While it is down, no heartbeats succeed and nothing is deleted.
  Nodes still apply their local loss deadline.

### Galera cluster

- **Write anywhere, certify at commit.** Concurrent conflicting writes from different Galera nodes, such as
  two voters deleting the same node, are resolved at certification: one commits and the others fail with a
  deadlock error (`ER_LOCK_DEADLOCK`, 1213). Ephemra treats that as "someone else won"; the next tick
  re-reads and sees 0 matching rows.
- **Stale reads.** Galera applies replicated write-sets asynchronously, so a read on one node can miss writes
  committed on another. Leave `wsrep_sync_wait = 0` for Ephemra's connections: causal reads (`1`) make reads and
  transaction starts (`BEGIN`) wait for the member to catch up, exactly when replication lags. That delays the
  sweep's snapshot reads, and the insert and delete transactions, so establishing instances too. Heartbeats are
  standalone `UPDATE`s, which `1` doesn't cover; they're delayed only indirectly, waiting for connections the
  delayed operations hold in a shared pool (with a separate heartbeat pool, only inserts share theirs). Ephemra doesn't set
  it either way; consistency settings are the application's. The principle: **observation can be eventually
  consistent; mutation must be safe.** See [Stale observations](#stale-observations).
- **Primary component.** Galera nodes outside the primary component reject queries. Ephemeral nodes connected to
  them stop heartbeating, and voters among them stop marking. The majority side deletes them after `N`; they
  have already given their instances up through their local loss deadline.
- **No cluster-wide row locks.** The delete's `SELECT … FOR UPDATE` locks only on the local node. Two voters
  deleting the same node through different database nodes can both lock it and run their hooks; certification
  then fails one of them at commit, rolling its hook back too. So the hook ran twice, but its changes commit once.
- **Clocks per node.** `NOW()` is evaluated on whichever Galera node runs the statement. Ephemra doesn't use
  database time for liveness decisions; timestamps are for diagnostics and anomaly checks only.
- **Small transactions.** Galera handles large write-sets poorly; each node is deleted in a transaction of its
  own.

The protocol's quorum and Galera's quorum are separate. Galera's quorum decides which database nodes accept
writes; Ephemra's quorum decides which voting nodes must agree before a node is deleted.

#### Stale observations

A Galera member applies the others' write-sets in commit order, after they commit. So a read there sees a
consistent state, but possibly an old one: the same a voter would see if its read had been delivered late. The
protocol already has to tolerate late reads, e.g. from a paused voter, and every decision does:

- **Stall detection.** A version seen late is timed from when it's seen, so lag only delays a stall. Lag that grows
  can make a live node, or a live voter, look stalled for `N`: the voter then writes a mark at an old version, and
  counts fewer live voters.
- **Quorum.** Counting fewer live voters lowers the voter's quorum, but never below `minQuorum`: with a quorum
  larger than its live set, it deletes nothing. Counting a dead voter as live only raises it. Live sets are each
  voter's own view anyway (see [Check](#2-check)); they guard against erroneous voters, not against stale ones.
- **Delete.** Safety rests on the delete, a write, not on what voters saw. Its locking read runs on the member's
  own data, which may be stale too, but if the node heartbeated after the version it's marked at, that heartbeat
  wrote the same row: either the member applies it first, and the delete matches no row or is aborted by the
  applier, or certification aborts the delete (`ER_LOCK_DEADLOCK`). So a delete commits only if no heartbeat
  committed after the marked version. Its voters timed the stall from when they first saw that version, after the
  heartbeat that wrote it was sent, so the owner's local deadline, counted from that send, has passed too.
- **Marks.** A mark upsert on a member that hasn't applied its node's insert fails the foreign key and is skipped,
  as for a deleted node; a later tick writes it.
- **Self-eviction.** A node gives an instance up at its local deadline, which reads nothing, or when its heartbeat
  matches no row (`RECORD_NOT_FOUND`). A heartbeat is an `UPDATE` run on the member's own data, and one that
  matches no row writes nothing, so nothing is certified: on a member that hasn't yet applied the instance's
  insert, it matches no row, and the node gives a healthy instance up, reporting `EXPIRED_WHILE_HEALTHY`. That
  takes a node's connections reaching another member than its insert's, lagging behind it by more than a
  heartbeat interval. It costs a new instance, never a wrong delete. Pinning a node's connections to one member
  would avoid it, but would make that member a single point of failure for the node, so Ephemra accepts it.
  `wsrep_sync_wait` covering `UPDATE` (`2`, which `1` doesn't include) would avoid it too, putting heartbeats
  behind the barrier as well.
- **Hooks.** Hooks read the member's data too. A hook that must see the others' writes makes its transaction
  conflict with them by writing a common row (see [Entity membership](#entity-membership)), or sets
  `wsrep_sync_wait` on its own connection.

## Implementation on Flower

Each node runs as Flows on a Flower engine you supply. Vert.x is used only inside `MySqlEphemraStore`, for
the reactive MySQL client, at the same version as `ViUnMySql` in
[flower-org/ViUn](https://github.com/flower-org/ViUn):

```groovy
api project(':flower')
api 'io.vertx:vertx-mysql-client:5.2.5'
api 'io.vertx:vertx-sql-client:5.2.5'
api 'io.vertx:vertx-core:5.2.5'
```

### Flows

**`HeartbeatFlow`**, one per `EphemeralNode`, keeps the node alive: a daemon that only ends when the node is
closed; see its diagram in [flows/HeartbeatFlow.md](flows/HeartbeatFlow.md).

- `START` starts the node's `ExpirySweepFlow` as a child Flow (`@FlowFactory`) if the node is voting.
- `ESTABLISH` inserts a new instance, in one transaction with the insert hook, and waits for
  it, at most `N - safetyMargin`; on failure, `BACKOFF` waits before the next attempt.
- `HEARTBEAT` sends the heartbeat and waits with `next(min(H, time to deadline))` for it or the close signal.
  An attempt that doesn't complete within `H`, e.g. on a stuck connection, is abandoned and retried at once,
  likely on another pooled connection, so one hung query can't use up the whole deadline. If the deadline passes
  first, the instance is given up while the query is still in flight, so a hung connection can't delay the
  decision. Ephemra doesn't rely on query timeouts for this. The abandoned queries still run, so they're bounded
  by `maxAbandonedOperations`; see [Connections and timeouts](#connections-and-timeouts). One that completes
  having updated the row renews the instance from its send, as a success decided in time would, unless the
  instance is lost or past its deadline by then. The Flow, possibly waiting on a retry, sees that the next time it
  checks the deadline: a retry that times out is then retried again rather than given up.
- `PAUSE` waits until `H` after the last successful heartbeat, or the insert, was sent, at once if that's passed;
  after a failed or withheld heartbeat, a shorter jittered retry delay from now (see
  [Keeping a node alive](#keeping-a-node-alive)). It never sleeps past the deadline, and wakes on close.
- On a loss, `EPHEMERAL_NODE_LOST` tells the listener and waits for its wrap-up before `ESTABLISH` starts anew.
  Past `wrapUpTimeout`, with `KEEP_WAITING`, `AWAIT_WRAP_UP` keeps waiting, one `wrapUpTimeout` at a time. Each instance's loss is a future, which `ExpirySweepFlow` watches.
- Waits that end for reasons other than their own future (a deadline, close) unregister that future from the
  event bus, so its late completion can't wake a later wait.

Waiting steps of both Flows follow one pattern. The Step Function registers what it waits for on the Flow's
event bus, next to the close signal, and returns `bus.next(timeout)` as is. Its Transit Function then handles
what fired, in this order: first the step's own future (its main logic; the result is read with `getNow`, as
the future has already completed), then nothing fired (the wait timed out, which it interprets from its own
state: an interval, a deadline, a retry delay), and last the close signal, handled by shared helpers. Any other
future is a bug, and fails the Flow.

**`ExpirySweepFlow`**, one per voting node, is the expiry sweep; see its diagram in
[flows/ExpirySweepFlow.md](flows/ExpirySweepFlow.md).

- `AWAIT_INSTANCE` waits until the node is established, and the sweep then votes as that instance.
- `WAIT` is `FlowEventBus.next(T)` on the Flow's `@EventBus`, with two futures registered: the instance's
  loss, and the close signal. So the sweep pauses for `T` between ticks, but wakes immediately when the
  instance is lost (stop voting, clear the stall map, back to `AWAIT_INSTANCE`) or on close.
- `READ`'s Transit Function runs Mark and Check on the stall map. `WRITE_MARK` then writes the voter's new marks,
  one upsert per step, and `DELETE` deletes the candidates, one conditional delete transaction per step, in the
  order of the node's sweep queue (below). Each item's result is handled in its transit, and the tick stops early
  if the instance is lost meanwhile. A tick with nothing to mark or delete goes straight from `READ` to `WAIT`.
- Like `HeartbeatFlow`'s waits, `READ`, `WRITE_MARK` and `DELETE` wait on the event bus, at most `sweepTimeout`,
  next to the instance's loss and the close signal. An operation that hangs, e.g. on a stuck connection, is
  abandoned. A read timeout ends the tick. A mark or delete timeout lets the tick move to the next target.
  Close never waits for a stuck query.
- Snapshot reads have a dedicated slot (EPH-35). Even if abandoned writes fill every write slot, a voter can
  still collect the observations needed to detect new stalls. If a read itself hangs, later ticks withhold
  their reads until it settles. They issue no writes because each plan needs a fresh snapshot.
- Writes run sequentially. Each can delay the next snapshot by up to `sweepTimeout`. A write that settles
  during the tick frees a slot for another target, so the slot count alone cannot bound the gap between
  snapshots. With immediate reads, two write slots, a 500 ms tick interval and a 2 s timeout, simulation
  measured a maximum gap of 4.5 s for two deletes with 7 s lock waits. Three deletes with 3 s lock waits
  reused a slot in the same tick and increased that gap to 6.5 s. Monitor `SweepHealth.sinceLastSnapshot`.
- The sweep queue keeps slow targets from starving the others (EPH-31). Within the budget, a tick ends at its
  first withheld operation. Worked in snapshot order, the same slow targets, e.g. ones waiting on a row lock, would
  come first on every tick and take each slot back as soon as it freed up, while a healthy target behind them
  waited forever. Instead, a node joins the queue at the back when it's first seen stalled, and goes to the back
  again each time a mark or delete on it is issued; a withheld one wasn't issued, so its node keeps its place.
  Each tick works on its marks and deletes in queue order, a node's mark before its delete, so a waiting target
  gets a slot after at most the targets ahead of it, and targets stalling later queue behind it. A node with an
  operation still running gets no other until it settles: it would likely wait on the same lock, and take a slot
  from another target. A node no longer stalled leaves the queue. The queue only orders: each tick still plans
  from a fresh snapshot, and the delete still checks the version and the marks in the database.

`Ephemra.registerFlows(engine)` registers both Flows before `engine.initialize()`, which validates them
along with your own Flows.

The diagrams in [flows/](flows/) are generated by Flower from the Flows' annotations, including their `note`s.
`FlowDiagramsTest` fails when they're out of date; regenerate them with
`EPHEMRA_UPDATE_DIAGRAMS=1 gradle :Ephemra:test --tests com.flower.ephemra.flow.FlowDiagramsTest`.

### Rules

- No JDBC, no `Thread.sleep`, and no blocking `get()` or `join()` anywhere in Ephemra. Every database call
  returns a future; Flower continues the Flow on its scheduler when the future completes.
- All waiting is Flower's: event bus waits with timeouts, and delayed Transitions. There are no Vert.x timers.
- Public API methods and `EphemraStore` return `CompletableFuture`. `MySqlEphemraStore` converts Vert.x
  `Future`s at its boundary.
- Transactions use flower-mysql-transactions' `GuardedTransactions.run`, which commits on success and rolls back
  on failure. It's guarded against a rollback the database doesn't report: on PXC, a conflict reported to a
  prepared statement's close is lost, later statements commit on their own, and the COMMIT succeeds with nothing to
  commit. MariaDB Galera reports it to the next command instead. Autocommit is off for the transaction, and a savepoint set after BEGIN is released right before the
  COMMIT; if it's gone, the transaction fails with `HiddenRollbackException`, which the store treats as a
  conflict. A connection it can't clean up (a ROLLBACK or the autocommit restore failing) is closed, like a
  timed-out hook's, never given back to the pool.
- The caller supplies the Flower engine and the `Pool`. Ephemra never shuts down or closes them.

### Scheduling and state

- Steps of one Flow run one at a time, so `ExpirySweepFlow`'s stall map needs no locks. What a node's two Flows
  share (`NodeRuntime`: the current instance, the close signal, the published status) is thread-safe,
  because Flower may run different Flows on different threads. Nodes share nothing but the engine and the store.
- Each Flow awaits one database operation at a time. Heartbeat operations, sweep writes and snapshot reads
  have independent limits on abandoned work. See [Connections and timeouts](#connections-and-timeouts).
- An expected failure in a step (a failed query, a timeout, a failing hook) is logged or reported, and never ends
  a Flow; the next tick still runs.
- A Flow ends only after close is requested. `NodeRuntime` supervises both Flows: one that ends otherwise, or
  with an exception (e.g. a store that throws instead of returning a failed future), fails the node closed:
  - the failure is recorded first, under the lock that publishes instances, so no instance is established after
    it: an insert that completes later is never exposed;
  - the node stops; a voting node stops voting, and its row is left for the other voters to delete;
  - an established instance is lost (`LossReason.FAILED`), so its id is no longer current, and its wrap-up runs.
    An instance is lost once: if the other Flow closes it too, it gets the same wrap-up, and once the failure is
    recorded, a loss for any other reason (e.g. the close the failure wakes the other Flow with) is `FAILED`;
  - an instance lost before the failure, whose wrap-up is still running, isn't lost again: the failure waits for
    that wrap-up, under the timeout decision its loss already made;
  - once those wrap-ups are done, under `wrapUpTimeoutPolicy`, the listener's `onFailed` is called, and `close()`
    completes, failing with the cause. `close()` waits until supervision has run, so it sees the failure.
  The application starts a new node to continue.
- Listener callbacks are queued, under that lock, in the order of the state changes they report, and made one at
  a time outside it: `onLost` never overtakes the `onEstablished` it ends, and application code never runs
  under the lock. The same goes for the lifecycle futures: publication, loss, failure and close are decided under
  the lock, which captures the very future each one completes (`established()`'s, an instance's loss), and the
  queue completes it outside the lock, in order. A loss replacing the next establishment's future meanwhile can't
  redirect the completion. Non-async continuations, the application's or a Flow's, run inline on completion, so
  they never run under a node's lock: e.g. two nodes whose `established()` continuations close each other can't
  deadlock.
- `EphemeralNode.close()` records the request under the lock that publishes instances, then completes the close
  signal; the node's Flows wake from their waits and end. Close and publication are decided under that lock, so
  whichever comes first wins. Close wins over an instance whose insert has succeeded but which isn't published
  yet, even if the insert already won the Flow's wait: `onEstablished` is never called for it, `established()`
  fails, and its row is left for voters to delete. An instance published first is lost (`CLOSED`) as usual.
- Withdrawal starts at the request, not at completion (EPH-32): once `close()` is called, or the node fails,
  `currentNodeId()` is null, `isCurrent` false, `remainingValidity()` zero and `established()` fails, though the
  Flows still hold the instance until they process its loss. The listener's `onLost` still gets the id for its
  wrap-up. An `onEstablished` queued just before the request may still be delivered after it.
- `System.nanoTime()` provides the monotonic clock; it doesn't block.

### Database access

- A tick reads nodes and marks with one query, so they come from one snapshot.
- Mark upserts are sent one by one, one per `WRITE_MARK` step, each committing on its own. One that fails
  doesn't stop the others or the tick; the next tick doesn't find the mark and writes it again.
- The same few statements run on every tick, so callers should enable prepared-statement caching
  (`MySQLConnectOptions.setCachePreparedStatements(true)`). On Galera, only with a driver that sends the parameter
  types again after a conflict: see flower-persistence-mysql's README.
- Hooks are bounded (a delete hook by `sweepTimeout`, a loss hook by `wrapUpTimeout`), so a hook that never
  completes fails its transaction. The store closes the physical connection underneath the pool: it rejects every
  later statement, so neither the hook's nor a `COMMIT` reaches the server, and quits; the server rolls the
  transaction back and frees its row locks, and the pool replaces the connection. Vert.x has no public API for this,
  so `PhysicalConnections` (in flower-mysql-transactions) uses its internals, written against 5.2.5; a Vert.x
  upgrade must re-run the timeout tests on MariaDB and Galera. A `KILL CONNECTION` the session sends on itself is no alternative: on Galera it
  commits the open transaction, and a `KILL` from another connection may reach another member. A
  rollback alone isn't enough: the timed-out hook may still hold the connection, and its later statements would
  commit on their own, or run in the next borrower's transaction (EPH-22). Only the connection's close proves the
  session ended: until then the transaction stays open and uncommitted, and the connection out of the pool, so a
  connection that can't be closed, e.g. after a Vert.x upgrade, is logged and leaves the operation outstanding until
  the idle timeout closes it; nothing else is tried. A statement the hook is running when it times out is waited
  for first, so bound statements with the server-side timeouts below.
- Galera certification conflicts arrive as a failed future with a `MySQLException` whose error code is 1213;
  MariaDB's snapshot isolation conflicts as 1020. Ephemra doesn't retry them inline: a delete is retried on the
  next tick, after a re-read, and an insert as the node's next attempt.
- A steady state adds no writes: marks are written only for stalled nodes, once per version.

### Connections and timeouts

Ephemra's waits time out, but its queries can't be cancelled: a wait that ends (on a timeout, the instance's loss,
or close) abandons the wait, not the query. The query keeps its connection, or its place in the pool's wait
queue, and may still commit later. The two kinds of timeout do different jobs, and both are needed:

- The **local loss deadline** decides whether an instance is still valid. It never waits for the database, so a
  hung connection can't delay a loss.
- **Database timeouts** end the abandoned work, and free its connection.

Each node has three independent limits on abandoned work. Let `M = maxAbandonedOperations` (default 2).

| Operations | Maximum still running after abandonment | What happens at capacity |
|---|---|---|
| Inserts and heartbeats | M | Establishment fails with `RejectedExecutionException` and backs off, or the heartbeat waits for the next interval |
| Marks and deletes | M | A withheld write ends the tick. The next tick can still read |
| Snapshot reads | 1 | The tick ends without a new plan until the outstanding read settles |

`abandonedHeartbeatOperations()` reports inserts and heartbeats. `abandonedSweepOperations()` sums outstanding,
abandoned and withheld counts across reads and writes. At most `M + 1` abandoned sweep operations can be
outstanding. A read can be withheld even when the combined count is only one.

For conservative pool sizing, allow one additional operation being awaited per Flow. That gives
`1 + M` for heartbeats and `2 + M` for the sweep per voter (four by default). This allowance overestimates
simultaneous sweep demand because an abandoned read prevents another read and a new write plan.
The read slot controls submission only. Reads still need a connection from `sweepPool`, so allow room
for them alongside slow writes, loss hooks and any other users of the pool.

Loss hooks are bounded too. With `KEEP_WAITING`, a node waits for each one, rollback included, before it
establishes a new instance, so it runs at most one at a time. With `CONTINUE`, a hook transaction still running
past `wrapUpTimeout`, e.g. waiting for a connection of a stuck sweep pool, is left behind, and more could pile up.
So a node runs at most `maxAbandonedOperations` loss hook transactions: a slot is reserved before each starts, and
released when it settles, independently of which timeout ended the wait for it. With none free, a lost instance's
hook isn't run, and counts as withheld: loss hooks are best effort, and cleanup that runs minutes late, after later
instances were established, is a hazard of its own (EPH-34). `abandonedLossOperations()` reports the counts:
running, abandoned past `wrapUpTimeout`, and withheld.

An abandoned operation is outstanding until it completes; nothing else frees its place. So every operation must
complete, which the client and the server enforce, not Ephemra:

| Setting | Why | Suggested |
|---------|-----|-----------|
| `NetClientOptions.setIdleTimeout` | **Required.** Closes a connection stuck at the network level, failing its query, and the server rolls its transaction back. Without it, a query on a dead connection can stay outstanding until TCP gives up, and the node withholds operations meanwhile. Longer than the longest legitimate statement | 30 s |
| `PoolOptions.setConnectionTimeout` | Bounds how long an operation waits for a connection | a few seconds |
| `PoolOptions.setMaxWaitQueueSize` | Bounds the pool's wait queue, especially when the pool is shared with the application | a bounded value, not the default unlimited |
| Server statement timeout (MariaDB `max_statement_time`, MySQL `max_execution_time` for reads), `innodb_lock_wait_timeout` | Ends a slow statement, or a long lock wait, on the server | a few seconds to tens of seconds |

Session variables can be set in the pool's connect handler.

`MySqlEphemraStore(heartbeatPool, sweepPool, tables)` gives heartbeats connection capacity of their own:
`heartbeatPool` serves inserts, with their insert hooks, and heartbeats; `sweepPool` serves the sweep, with its delete
hooks, and loss hooks. Stuck sweeps or slow hooks then can't take the connections heartbeats need.

A late completion of an abandoned operation is harmless to the protocol:

- a heartbeat bumps the version of a live instance, which renews it locally if it's still current and within its
  deadline (it was sent before the deadline, so it renews no more than a success in time would), or matches no
  row, or bumps the version of an instance its owner has already given up (EPH-27). That last one restarts every voter's stall timer, so the dead row, and
  anything claimed on it, stays longer before voters delete it: about another detection latency (see
  [Configuration](#configuration)), with `X` in place of `N` if its policy keeps it valid longer, plus any slow
  ticks or wait for a quorum. It delays cleanup only: the owner gave the instance up at its own deadline, whatever
  the row says;
- an insert adds a row no one heartbeats, which voters delete, running the delete hook;
- a mark records what its voter observed at a version; it counts only while the node is still at that version;
- a delete rechecks the version and the quorum in its own transaction.

### Callbacks

- **Store hooks** (`StoreInsertHook`, `StoreDeleteHook`, `StoreLossHook`) change persisted data; the
  `EphemeralNodeListener` starts and wraps up local work, outside any transaction. Store hooks run inside a
  transaction and return a future: insert hooks in the insert transaction, delete hooks in the delete transaction,
  and loss hooks in one of their own (see [Entity membership](#entity-membership),
  [Delete hooks](#delete-hooks) and [Loss hooks](#loss-hooks)). With `MySqlEphemraStore` they run on the
  transaction's Vert.x context. Blocking or long-running work must not run inside a hook; start it after the
  commit or queue it.
- Anomaly callbacks run on a Flower thread, and must not block (EPH-25).
- `EphemeralNodeListener` callbacks must not block either. They're queued in the order of the state changes they
  report and run one at a time, by whichever thread gets to them: usually a Flower thread, but also whoever
  completes a wrap-up, as `onFailed` waits for one. That may be the listener's own `onLost` future's thread, the
  Vert.x event loop of a loss hook's transaction, or the JDK's timer for `wrapUpTimeout`; callbacks queued behind
  it run there too.

### Code layout

| Package | Contents |
|---------|----------|
| `com.flower.ephemra` | The API: `Ephemra` (`registerFlows`, and the `node(...)` builder), `EphemeralNode`, `EphemeralNodeListener`, `LossReason`, `EphemraConfig`, `WrapUpTimeoutPolicy`, `AbandonedOperations`, `SweepHealth`, `NodePolicy`, `StoreInsertHook`, `InsertedNode`, `StoreDeleteHook`, `DeletedNode`, `StoreLossHook`, `LostNode`, `Anomaly`. |
| `com.flower.ephemra.store` | The storage SPI: `EphemraStore`, and the rows and requests it exchanges (`EphemeralNodeRecord`, `StoredPolicy`, `EphemeralNodesSnapshot`, `NodeMark`, `DeleteRequest`). |
| `com.flower.ephemra.mysql` | `MySqlEphemraStore`, the SQL from this doc, `MySqlTables` (configurable, validated table names, and the schema's `CREATE TABLE` statements for them), and `ephemra-schema.sql`. Transactions, and closing a timed-out hook's connection (`PhysicalConnections`, the one use of Vert.x internals), are flower-mysql-transactions'. The only package that uses Vert.x. Ephemra doesn't create tables itself. |
| `com.flower.ephemra.flow` | Internals: `HeartbeatFlow`, `ExpirySweepFlow`, `EphemeralNodesObservationState` (stall map, Mark/Check logic without I/O), `NodeRuntime` (one node: the `EphemeralNode` implementation and the state its Flows share), `EphemeralNodeInstance`, `AbandonedWork` (a Flow's bound on abandoned operations), `SweepQueue` (the order the sweep works on its targets in) and `SweepTicks` (tick outcomes, for `SweepHealth`). Some are public so that `Ephemra` can run them; they aren't API. |

Dependencies point from `mysql` and `flow` to `store` and the API package; `store` depends only on the API
package. `Ephemra` is the one class that reaches into `flow`.

Tests run each simulated process on its own Flower engine, backed by a virtual-time `ScheduledExecutorService`
that can be paused to model a crashed or frozen process with all its nodes. This drives the failure scenarios
deterministically, against an in-memory store. `MySqlEphemraStoreIT` runs the store and the whole protocol
against a real database when `EPHEMRA_MYSQL_HOST` is set; see the README.

## Configuration

`EphemraConfig` fields; the builder starts from these defaults.

| Setting | `EphemraConfig` field | Meaning | Default |
|---------|-----------------------|---------|---------|
| `H` | `heartbeatInterval` | Pause between a node's heartbeats; a failed one is retried sooner (see [Keeping a node alive](#keeping-a-node-alive)) | 3 s |
| `N` | `expiryThreshold` | Stall time before a voter marks a node, or stops counting a voting node as live | 10 s (≥ 3 × `H`) |
| `T` | `tickInterval` | Pause between a voting node's Mark/Check/Delete ticks; `T + N / 1000 ≤ safetyMargin` | 2 s (≤ `H`) |
| | `safetyMargin` | A node gives an instance up this much earlier than `N` | 3 s |
| | `minQuorum` | Lower bound on `Q`; 2 or more recommended in production (see [Check](#2-check)) | 1 |
| | `timestampTolerance` | Allowed timestamp disagreement before an anomaly | 30 s |
| | `wrapUpTimeout` | How long `onLost`'s wrap-up may take before `wrapUpTimeoutPolicy` applies; bounds the loss hook | 10 s |
| | `wrapUpTimeoutPolicy` | Past `wrapUpTimeout`: keep waiting (`KEEP_WAITING`), or establish a new instance anyway (`CONTINUE`) | `KEEP_WAITING` |
| | `sweepTimeout` | How long one sweep operation (the read, one mark, one delete with its hook) may take before the sweep abandons it | 5 s |
| | `maxAbandonedOperations` | Limit on abandoned inserts and heartbeats, and independently on abandoned marks and deletes. Snapshot reads have a fixed limit of one (see [Connections and timeouts](#connections-and-timeouts)); at least 1 | 2 |
| | `deleteHookVersion` | The cleanup contract this node's instances require of their deleting voter, and its own delete hook fulfils (see [Delete hook versions](#delete-hook-versions)) | `""` (unversioned) |
| | `acceptsDeleteHookVersions` | Further versions this voter's delete hook cleans up; local | none |

Failed attempts to establish an instance are retried after `H`, doubling up to `N`
(`EphemraConfig.retryDelay`).

Construction fails unless `safetyMargin < N` and `H < N - safetyMargin`, or nodes would give up their
instances between heartbeats; and unless `T + N / 1000 ≤ safetyMargin`, or a tick firing early after a clock
jump could let voters delete an instance its owner still holds (see [Mark](#1-mark)).

Nodes in the same group can have different settings. Voters use each node's own
[group policy](#group-policy), which includes `N`, `safetyMargin`, `minQuorum` and `deleteHookVersion`.
Each instance stores its owner's config as JSON in `ephemeral_node.config`.
A voting node's `lastSeenConfigs()` lists the configs from its last snapshot. A missing or unreadable config
appears as `null`. See [Unknown policies](#unknown-policies) for how voters handle it.

Worst-case detection latency, from a node's last committed heartbeat to its row's deletion, is about
`(ceil(N / T) + 2) × T`, plus the ticks' own durations (EPH-26): 14 s or more with the defaults. A voter's first
read of the last version can come up to `T` after it; it marks after `ceil(N / T)` further reads, `T` apart; and
the marks of voters that marked in the same tick show up to each other one read later. For a node whose
[group policy](#group-policy) keeps it valid longer, `X` replaces `N`. Slow ticks, a delete abandoned at
`sweepTimeout`, or too few live voters to make `Q` delay it further.

## Failure scenarios

| Scenario | Outcome |
|----------|---------|
| A process crashes | Its nodes' versions stop changing; after `N`, voters mark them; once `Q` marks match, one voter deletes each and runs the hook. |
| A process pauses (GC, VM freeze) longer than `N` | Its instances are deleted; on resume their local deadlines have passed, so each node reports a loss and establishes a new instance. |
| A heartbeat hangs | It's abandoned after `H` and retried at once; the instance is lost only if no heartbeat succeeds before the local deadline, the abandoned one included, if it completes in time. |
| A voter's sweep query or delete hook hangs | After `sweepTimeout` the sweep abandons the operation. A hung read blocks new plans until it settles. A hook past `sweepTimeout` fails its transaction: the store closes its connection, which rolls back, so nothing the hook writes afterwards takes effect. |
| Voters heartbeat, but their sweeps fail | They count in the quorum without voting; past `V - Q` such voters, nothing is deleted. `sweepHealth()` shows it, and each logs a warning; alert on it rather than lowering the quorum. |
| Queries keep hanging, e.g. a degraded database | At capacity, each category withholds work until an operation settles, e.g. on connection idle timeout. A hung snapshot read blocks new sweep plans. If heartbeats also stall, the node loses its instance at its deadline and new attempts back off. |
| A node loses the database briefly | Failed heartbeats are retried with backoff and jitter, every `H / 20` to `H`, and more often near the deadline; once one succeeds before the deadline, the instance carries on. |
| A node can't reach the database | It reports its instance lost at its local deadline, retries establishing new ones with backoff, and succeeds once the database is back. |
| The last two nodes of an entity are deleted on different Galera members, or a replacement's insert races the last delete | With hooks that keep a status, both transactions write the entity's row: certification commits one and aborts the other, which is retried; the status settles to match the rows. See [Entity membership](#entity-membership). |
| Creating an instance fails or hangs | The attempt counts as failed after at most `N - safetyMargin`, and is retried with a new instance. A row that was inserted anyway is deleted by voters. |
| A node heartbeats while being deleted | Either the heartbeat commits first (version changes, the delete matches no row) or the delete commits first (the heartbeat matches no row). Never both. |
| A process's wall clock is skewed | Its timestamps are reported (`FUTURE_TIMESTAMP`, `MARK_TIME_MISMATCH`); its nodes' liveness and deletes are unaffected. |
| One voter has a fast clock or a bug | If it still sees the other voters as live, it can't reach `Q` alone. A jump of its monotonic clock can't make them look stalled (marks need `ceil(N / T)` reads too, and `T + N / 1000 ≤ safetyMargin` covers a tick that fires early). But a voter that does see the others as stalled can delete alone when `minQuorum` is 1: use `minQuorum(2)` or more to guard against it. Timestamp disagreements are reported. |
| Nodes have different group policies | Each voter waits for each node's own validity, and uses the higher `minQuorum`; it reports the difference (`POLICY_MISMATCH`), and doesn't delete a node whose delete hook version it doesn't accept. A node whose policy it can't read is never deleted (`UNKNOWN_POLICY`). |
| Two voters delete the same node | One commits; the other matches no row or gets a Galera certification conflict, after its hook may have run. The hook's changes commit once. |
| A voter's instance is lost | Its sweep stops marking and deleting, also in a step chosen before the loss, which rechecks right before sending; one sent just before, or between that check and submission, may still complete, safely (see [Voting nodes](#voting-nodes)). It clears its stall map, and votes as the new instance once established. |
| One of a node's Flows ends unexpectedly | The node fails closed: its instance is lost (`FAILED`), it stops, a voter stops voting; `established()` and `close()` fail, and `onFailed` is called. |
| A node is closed | From the call on, it reports no current instance and `established()` fails; its listener is told it's lost (`CLOSED`); the row is left for voters to delete. |
| Galera partition | Minority side can't write; majority side deletes the minority's nodes after `N`. |
| A Galera member lags | Voters reading from it see nodes late: they may mark live nodes and count fewer live voters, never quorums below `minQuorum`; deletes of nodes that heartbeated since abort at certification. A heartbeat reaching it before it applied its instance's insert matches no row: the node gives that instance up, reporting `EXPIRED_WHILE_HEALTHY`, and establishes a new one. See [Stale observations](#stale-observations). |
| Many voters die at once | Dead voters drop out of each survivor's live set after `N`, so the survivors can still reach quorum, down to `minQuorum`. |
| No voting node runs | Nothing is deleted until one does. |

## Open questions

1. **Reference time.** What is the "precise time signal" (сигнал точного времени): NTP-synchronized host
   clocks, the time of one designated database node, or something external? This doc uses it only for
   anomaly checks, not for liveness.
2. **Should timestamp anomalies block deletes?** Answered: no, they're only reported (see [Check](#2-check)).
   Blocking would make deletes depend on synchronized wall clocks, and a dead node with a skewed timestamp
   could never be deleted.
3. **Named nodes.** Locks and leader election need unique names. A dead node's row blocks re-creating the same
   name until voters delete it, `N` after its last heartbeat. Should names live in a separate unique table?
4. **References.** Answered: your tables' references to ephemeral nodes are deleted by a delete hook (see
   [Delete hooks](#delete-hooks)), or by `ON DELETE CASCADE` foreign keys.
5. **Anomaly sink.** Log and callback only, or also an `ephemeral_anomaly` table so all nodes can see them?
6. **Scale.** Every voting node reads all nodes every tick (`voters × nodes` row reads per tick). Is
   that acceptable for the expected sizes, or should voters shard the work?
