The store now inserts only the node and runs the application hook in the same transaction. I’ll check whether the migration and hook examples preserve owner status under concurrent changes.

## Verdict

**EPH-21 is correctly implemented in the core store.** The separation of responsibilities is substantially better, and I would retain the design. However, I found one significant migration problem, a backward-compatibility concern, and some weaknesses in the regression tests.

I reviewed Ephemra commit `e5d7c55` against its predecessor, including all 14 changed files and the original EPH-21 requirements.

| Area | Assessment |
|---|---|
| Correctness | 🟢 Core requirements satisfied |
| Design | 🟢 Clean separation of responsibilities |
| Usability | 🟡 Good API, migration guidance needs improvement |
| Concurrency | 🟢 Sound approach, subject to documented database semantics |
| Backward compatibility | 🟡 Intentional behavioral break requiring care |
| Regression coverage | 🟡 Substantial, with some gaps |

## 1. Findings

### 🟠 High — The documented migration order is incorrect

**Location:** [README.md:171–190](Ephemra/README.md#L171-L190)

The instructions say:

> So upgrade every node first, then move the columns to your table, keeping their data.

But subsequently say:

> Switch your hooks to `worker` in the same release as the upgrade.

These instructions contradict each other.

Following them literally produces two possible failure modes:

- **Deploy new hooks first:** The `worker` table doesn't exist yet. Establishment and deletion transactions fail.
- **Deploy the new library with old hooks first:** Membership serialization disappears, allowing concurrent membership changes to produce incorrect status.

There is also a data-preservation problem during a rolling migration: old nodes can continue modifying `ephemeral_entity` after its contents have been copied, and those updates can be lost when the columns are dropped.

**Recommendation:** Document a safe, coordinated migration as the default:

1. Stop all participating nodes and allow outstanding transactions to finish.
2. Create the application extension table.
3. Copy existing data.
4. Deploy the new library and matching hooks.
5. Restart the nodes.
6. Verify membership consistency.
7. Drop the obsolete columns after verification.

Document a zero-downtime migration separately if needed. It requires a transitional strategy that preserves a common serialization point.

Also account for older installations that have `status` but no `membership_version`; the current migration SQL assumes both exist.

### 🟡 Medium — Existing hooks can silently lose their correctness guarantees

**Location:** [MySqlEphemraStore.java:179–190](Ephemra/src/main/java/com/flower/ephemra/mysql/MySqlEphemraStore.java#L179-L190), [README.md:184–188](Ephemra/README.md#L184-L188)

Previously, an application could implement an insert hook as simply:

```sql
UPDATE ephemeral_entity
SET status = 'ONLINE'
WHERE ephemeral_entity_id = ?
```

The library guaranteed the row's existence and serialized membership changes.

After EPH-21, the same application:

- Still compiles.
- Can start successfully.
- Can establish nodes successfully.
- Can silently update zero owner rows.
- Can lose its membership serialization guarantee.

This is an **intentional behavioral compatibility break**, not an implementation mistake. Nevertheless, it is especially dangerous because there may be no visible failure.

The README discusses the change, but I would make it prominent at the beginning of the upgrade section:

> **Breaking change:** Ephemra no longer creates owner entities or serializes membership changes on their behalf. Applications relying on either behavior must update their hooks before deployment, even if they retain their existing database schema.

I would not introduce a compatibility mode into the core.

### 🟡 Medium — The Galera race test does not exercise the recommended delete hook

**Location:** [MySqlEphemraStoreIT.java:1019–1047](Ephemra/src/test/java/com/flower/ephemra/mysql/MySqlEphemraStoreIT.java#L1019-L1047)

The documentation explicitly explains why a plain `SELECT` can observe a stale transaction snapshot, and recommends checking membership within the status `UPDATE`.

However, the Galera test helper `offlineIfLastAfter()` uses:

```sql
SELECT COUNT(*)
FROM ephemeral_node
WHERE owner_entity_id = ?
  AND ephemeral_node_id <> ?
```

It then conditionally executes a separate status update.

This is useful for constructing the certification race, and the test remains valuable. But it does not demonstrate that the actual recommended hook works under that race.

**Recommendation:** Have both transactions execute the real `OFFLINE_IF_LAST` hook, then rendezvous before commit. This preserves the forced transaction overlap while exercising the documented implementation.

I would also strengthen the assertions in that test:

```java
assertFalse(committed1 && committed2);
```

This permits both transactions to fail. Likewise, `succeeded()` treats every `ExecutionException` as an expected conflict, potentially masking unrelated database failures.

Assert the expected conflict outcome and distinguish certification failures from unexpected errors.

### 🟡 Medium — Single-server concurrency tests depend on timing

**Location:** [MySqlEphemraStoreIT.java:829–943](Ephemra/src/test/java/com/flower/ephemra/mysql/MySqlEphemraStoreIT.java#L829-L943)

Several race tests use the following pattern:

```java
Thread.sleep(500);
assertFalse(bumped.isDone());
```

This does not establish that the second transaction actually reached the conflicting statement. It may simply not have been scheduled yet.

Moreover, a locking membership check can itself block a competing node operation before that operation reaches the worker row. Consequently, the test may pass without proving that the worker row provided serialization.

**Recommendation:** Introduce an explicit signal immediately before submitting the competing membership update, and distinguish node-lock contention from worker-row contention where practical.

The existing final-state assertions are good and should remain.

### ⚪ Low — The simulation transaction abstraction promises more atomicity than it provides

**Location:** [InMemoryEphemraStore.java:38–55](Ephemra/src/test/java/com/flower/ephemra/InMemoryEphemraStore.java#L38-L55)

The new transaction abstraction stages application writes:

```java
private final List<Runnable> writes = new ArrayList<>();
```

At commit:

```java
writes.forEach(Runnable::run);
```

This is a good improvement over restoring a snapshot of the entire application's entity map, which could inadvertently undo unrelated concurrent transactions.

However, if a staged operation throws, the node may already have been inserted or removed, and preceding application writes may already have taken effect.

That contradicts the abstraction's atomicity documentation.

This is a test-fixture limitation, not a production bug. I would either specify that staged operations must be non-throwing or implement transactional state replacement if simulations need to model commit failures.

## 2. What was implemented well

### Ownership is now correctly separated

[MySqlEphemraStore.java](Ephemra/src/main/java/com/flower/ephemra/mysql/MySqlEphemraStore.java)

The production paths now have the right responsibilities:

| Operation | Node | Marks | Owner entity |
|---|---|---|---|
| Establish | Insert | — | Untouched |
| Heartbeat | Update | — | Untouched |
| Vote | — | Upsert | Untouched |
| Expire | Delete | Delete | Untouched |
| Re-establish | Insert | — | Untouched |

Application hooks can still modify application-owned state transactionally.

This is exactly the boundary I would want for Ephemra.

In particular, the implementation correctly avoids replacing the old entity upsert with an existence check. That would still impose application lifecycle semantics on the library.

### The schema is correct

[ephemra-schema.sql](Ephemra/src/main/resources/com/flower/ephemra/mysql/ephemra-schema.sql)

The base entity table is now appropriately minimal:

```sql
CREATE TABLE IF NOT EXISTS ephemeral_entity (
  ephemeral_entity_id VARCHAR(64) NOT NULL PRIMARY KEY
) ENGINE = InnoDB;
```

The implementation also correctly retains:

- `owner_entity_id` on nodes.
- The owner lookup index.
- The absence of a foreign key from nodes to entities.
- The existing table naming and prefixing API.
- The ability to operate against the previous schema.

The absence of the foreign key is important. Otherwise, Ephemra would indirectly impose entity existence and retirement rules.

### Membership serialization has moved to the correct layer

[InsertHook.java](Ephemra/src/main/java/com/flower/ephemra/InsertHook.java) · [DeleteHook.java](Ephemra/src/main/java/com/flower/ephemra/DeleteHook.java)

The application-owned extension table is the right solution for applications that need materialized membership state.

Both hooks write the same application row, preserving the serialization mechanism without forcing its cost on applications that don't need it.

The explicit version increment is important because setting an already-online worker to `ONLINE` may not produce a physical row change sufficient for Galera certification.

The recommendation to derive membership from node rows whenever possible is also excellent.

### Transactional error handling has improved

[MySqlEphemraStore.java:359–391](Ephemra/src/main/java/com/flower/ephemra/mysql/MySqlEphemraStore.java#L359-L391)

Unwrapping `CompletionException` before classifying MySQL errors is a useful accompanying fix.

Previously, a conflict originating from a dependent hook stage could be wrapped and fail to receive the intended conflict handling.

The implementation retains the distinction between expected transaction conflicts and unrelated database failures.

## 3. Regression assessment

| Potential regression | Assessment |
|---|---|
| Recreating retired owners | Fixed |
| Modifying existing owners without hooks | Fixed |
| Unnecessary same-owner write conflicts | Removed from core |
| Establishing nodes without registered owners | Supported, intentionally |
| Heartbeat behavior | Unchanged |
| Expiry quorum verification | Preserved |
| Mark cleanup | Preserved |
| Hook transaction boundaries | Preserved |
| Failed hook rollback | Preserved in production |
| Fencing | No direct regression identified |
| Independent table groups | Preserved |
| Existing Java API compatibility | Preserved |
| Existing application membership hooks | **Behavioral break** |
| Existing schema compatibility | Preserved for the new library |
| Rolling upgrades | **Requires better migration strategy** |

One concurrency trade-off is worth noting: membership-aware applications now acquire the node lock before the application membership lock. Concurrent same-owner operations can consequently encounter additional deadlock scenarios compared with the previous owner-first ordering.

The existing whole-transaction conflict handling makes that an acceptable trade-off, rather than a correctness defect. Applications that don't maintain membership state benefit from eliminating the owner lock altogether.

## 4. Test coverage

The new ownership tests are well targeted.

In particular, [MySqlEphemraStoreIT.java:706–797](Ephemra/src/test/java/com/flower/ephemra/mysql/MySqlEphemraStoreIT.java#L706-L797) covers the important distinctions between:

- An existing owner.
- A retired owner.
- An owner that never existed.
- An application that explicitly rejects missing owners.
- Actual node lifecycle operations.

I would add three more regression cases:

| Test | Purpose |
|---|---|
| Run the lifecycle after dropping `ephemeral_entity` entirely | Prove the operational store has no hidden dependency on the base table, including reads. |
| Run against the previous schema with populated `status` and `membership_version` | Prove upgrade compatibility and preservation of legacy data. |
| Execute the documented migration against populated legacy tables | Verify the migration itself, including data preservation. |

The first test does not imply removing the base table from the distributed schema. It simply verifies the intended runtime independence.

**Validation limitation:** This was a static review. Gradle was unavailable and the repository has no Gradle wrapper, so I could not independently execute the unit, MySQL, or Galera integration tests.

## 5. Recommendation

**Keep the implementation. Fix the migration instructions before closing EPH-21.**

I would prioritize the remaining work as follows:

1. Correct the migration sequence and prominently document the behavioral compatibility break.
2. Strengthen the Galera test to exercise the documented hook and reject unexpected failures.
3. Add legacy-schema and migration regression tests.
4. Improve the concurrency test synchronization and simulation transaction contract.

I found no production-store correctness defect that warrants redesigning EPH-21. The principal remaining risk is how existing applications transition to the new ownership model, not the ownership model itself.