<!-- docs/ADR.md
     Architecture Decision Records for the EDOP project.
     Each ADR documents a significant architectural choice: the context that drove it,
     the options that were considered, the decision made, and its consequences.
     New records should be appended in ascending ID order. -->

# Architecture Decision Records — EDOP

## What Are ADRs?

An Architecture Decision Record (ADR) is a short document that captures a significant technical decision made during the life of a project. It records not just *what* was decided, but *why* — the problem being solved, the options that were weighed, and the trade-offs that were accepted.

ADRs matter because code alone cannot explain intent. Six months from now, when a new developer asks "why are we using Kafka instead of RabbitMQ?", the answer should not require reverse-engineering the codebase or tracking down the original author. It should be readable in five minutes.

These five ADRs document the most consequential architectural choices in the EDOP system: decisions whose consequences are felt across every service and that would be costly to reverse.

---

## Index

| ID | Title | Status | Date |
|----|-------|--------|------|
| ADR-001 | Message Broker — Apache Kafka over RabbitMQ | Accepted | 2026-06-08 |
| ADR-002 | Saga Pattern for Distributed Transactions | Accepted | 2026-06-08 |
| ADR-003 | Optimistic Locking for Inventory Concurrency | Accepted | 2026-06-08 |
| ADR-004 | Redis for Both Rate Limiting and Inventory Cache | Accepted | 2026-06-08 |
| ADR-005 | Raw pg Queries Instead of an ORM | Accepted | 2026-06-08 |

---

## ADR-001: Message Broker — Apache Kafka over RabbitMQ

**Date:** 2026-06-08
**Status:** Accepted

### Context

EDOP is a distributed order pipeline. Placing a single order triggers work across four independent services: Inventory Service reserves stock, Payment Service charges the customer, Notification Service emails the user, and Search Service updates the product index. All four reactions must happen, but they must happen independently — no service should be waiting on another, and none should be able to cause another to fail.

The system needed an asynchronous messaging layer that could deliver the same event to multiple consumers without coordination between them, and that could recover gracefully when a service crashed mid-processing.

### Decision

**Apache Kafka**, running in KRaft mode (no ZooKeeper) on `localhost:9092`, is the message broker for all inter-service communication. Kafka topics defined for EDOP are:

- `order.created`
- `order.inventory.reserved`
- `order.payment.success`
- `order.payment.failed`
- `order.inventory.rollback`
- `order.fulfilled`
- `order.cancelled`

### Reasons

- **Independent multi-consumer fan-out.** Kafka's consumer group model lets every service subscribe to the same topic independently. When `order.fulfilled` is published, Inventory Service, Notification Service, and Search Service each receive a copy via their own consumer group. RabbitMQ deletes a message the moment one consumer reads it — achieving fan-out would require manual exchange and binding configuration for every new consumer.

- **Event replay on crash recovery.** Kafka retains messages for a configurable period and tracks each consumer's position (offset) independently. If Inventory Service crashes and restarts, it resumes exactly from the last committed offset — no messages are missed or duplicated. RabbitMQ loses unacknowledged messages when a queue is not durable, and durable queues still cannot replay already-consumed messages.

- **Immutable event log as audit trail.** Every event Kafka ever received is permanently stored in topic order. The complete lifecycle of any order — from `order.created` through to `order.fulfilled` or `order.cancelled` — can be reconstructed by replaying the log. This is invaluable for debugging production incidents and for compliance purposes.

- **Offset-based exactly-once semantics.** Each consumer group records its own committed offset. A service can crash and restart without any central coordination: it simply reads from its last saved offset. This eliminates the need for deduplication logic in most cases.

- **Partitioned topics enable parallel processing.** Kafka topics are partitioned, allowing multiple instances of the same service to process events in parallel without stepping on each other. Scaling a consumer is a matter of adding instances to the same consumer group.

### Alternatives Considered

- **RabbitMQ.** A mature, battle-tested message broker that excels at task queues, work distribution, and simple pub/sub. Rejected because its fundamental delivery model — messages are deleted after consumption — is incompatible with the multi-consumer fan-out and replay requirements of EDOP. Implementing fan-out in RabbitMQ requires a topic exchange with one queue bound per consumer, which must be configured in advance for every consumer that will ever exist.

- **Synchronous HTTP calls between services.** The simplest approach — Order Service directly calls Inventory Service, which calls Payment Service. Rejected outright because it creates hard coupling: if Inventory Service is slow or down, Order Service fails. This defeats the purpose of the microservices architecture and introduces cascading failure risk.

### Consequences

- **Added complexity:** Kafka requires more initial setup than RabbitMQ — KRaft configuration, topic creation scripts, consumer group management, and offset monitoring.
- **Higher resource footprint:** Kafka is JVM-based and consumes meaningfully more memory than RabbitMQ, which is Erlang-based and lightweight. On a development machine this is noticeable.
- **Operational gains:** fault tolerance through offset tracking, event replay for crash recovery, a permanent audit trail, and a clean pattern for adding new consumers without touching existing services.

---

## ADR-002: Saga Pattern for Distributed Transactions

**Date:** 2026-06-08
**Status:** Accepted

### Context

Placing an order requires three writes to three different databases:

1. Order Service writes a new order record (status: `pending`).
2. Inventory Service decrements stock for each item.
3. Payment Service charges the customer and records the transaction.

In a traditional monolithic application, these three writes would be wrapped in a single database transaction. If step 3 fails, the database rolls back steps 1 and 2 automatically — the system is always consistent.

In EDOP, each service owns its own database. There is no mechanism to issue a single transaction that spans three separate PostgreSQL connections. The system needed a strategy for maintaining consistency across service boundaries without distributed locking.

### Decision

**Choreography-based Saga pattern.** Each service reacts to a Kafka event by performing its local work, then publishing a new event announcing the outcome. There is no central coordinator — services discover their role through the topics they subscribe to.

The happy path:

```
Order Service      → publishes order.created
Inventory Service  → consumes order.created, reserves stock, publishes order.inventory.reserved
Payment Service    → consumes order.inventory.reserved, charges card, publishes order.payment.success
Order Service      → consumes order.payment.success, sets status = fulfilled, publishes order.fulfilled
```

The failure path (payment fails):

```
Payment Service    → publishes order.payment.failed + order.inventory.rollback
Inventory Service  → consumes order.inventory.rollback, restores reserved stock
Order Service      → consumes order.payment.failed, sets status = cancelled, publishes order.cancelled
```

### Reasons

- **No central coordinator means no single point of failure.** In a choreographed saga, each service is independently responsible for its slice of the workflow. If Notification Service goes down, the order still processes — notifications simply queue up until it recovers.

- **Compensating transactions provide eventual consistency.** When payment fails, the system does not leave inventory permanently decremented. The `order.inventory.rollback` event triggers Inventory Service to undo its earlier reservation. This is the distributed equivalent of a database rollback, implemented through explicit domain events.

- **Services remain loosely coupled.** Adding a new downstream service — say, a fulfillment or shipping service — means subscribing it to `order.fulfilled`. No existing service needs to be modified. No central registry needs to be updated.

- **The full saga is observable.** Because every step is a Kafka event, the complete saga chain for any order can be replayed from the log. Debugging a failed saga is a matter of reading the event sequence for that order ID.

### Alternatives Considered

- **Orchestration-based Saga (central coordinator).** A dedicated Saga Orchestrator service explicitly tells each participant what to do next, waits for acknowledgements, and handles rollback centrally. Rejected because it introduces a single point of failure — if the orchestrator crashes mid-saga, all in-flight orders are stranded with no automatic recovery. It also creates a tight coupling where the orchestrator must know the internal API of every participant.

- **Two-Phase Commit (2PC).** A distributed transaction protocol where all participants vote to commit, and a coordinator decides. Rejected because it requires all participants to hold database locks simultaneously during the voting phase. Under load this causes severe bottlenecks — a slow Payment Service would block all inventory writes. 2PC also has well-known failure modes (coordinator crash mid-vote) that require manual intervention to resolve.

### Consequences

- **Harder to visualise.** The saga flow is spread across four services and seven Kafka topics. Understanding the full workflow requires reading multiple consumers and producers rather than one function.
- **Compensating transactions must be correct.** If the rollback logic in Inventory Service has a bug, inventory will be permanently inconsistent. These paths require careful testing, including failure injection.
- **Eventual (not immediate) consistency.** There is a window of time between payment failure and inventory restoration where the stock count is temporarily incorrect. This is acceptable for EDOP but must be understood by anyone building on top of these services.
- **Gains:** no single point of failure, services can be deployed and restarted independently, adding consumers requires zero changes to existing code.

---

## ADR-003: Optimistic Locking for Inventory Concurrency

**Date:** 2026-06-08
**Status:** Accepted

### Context

Product stock is a shared, contended resource. In a production system, hundreds of orders for the same product can arrive within seconds of each other. Without concurrency control, the following race condition is possible:

1. Request A reads product row: `stock = 5, version = 3`.
2. Request B reads product row: `stock = 5, version = 3`.
3. Request A reserves 5 items, writes `stock = 0, version = 4`.
4. Request B also reserves 5 items, writes `stock = -5, version = 4`.

The result is negative stock — the system has sold items it does not have. This is the classic overselling problem.

### Decision

**Version-column optimistic locking.** Every product row in the `inventory` table carries an integer `version` column, starting at 1 and incrementing on every update.

The reservation query reads the current version, then performs a conditional update:

```sql
UPDATE inventory
SET    quantity = quantity - $1,
       version  = version + 1
WHERE  product_id = $2
  AND  version    = $3
  AND  quantity  >= $1
RETURNING *;
```

If another request modified the row between the read and this write, `version` will no longer match `$3`. The `UPDATE` affects zero rows. The application detects this (rowCount === 0), waits briefly, and retries from a fresh read. After a configurable maximum number of retries, the reservation fails with a conflict error.

### Reasons

- **No locks held between read and write.** With optimistic locking, the database holds no locks during the time it takes to process the request. Every other request to the same row can proceed freely. This is critical for high-throughput scenarios where many concurrent orders arrive for the same product.

- **Conflict detection is atomic and guaranteed.** The `WHERE version = $3` clause and the write happen atomically inside PostgreSQL. There is no gap where two requests can both see the version as matching — only one will succeed.

- **Simple to reason about.** The version column is visible in the database, the query is explicit, and the retry logic is straightforward. There are no external systems involved.

- **Naturally prevents overselling.** The `AND quantity >= $1` condition in the same atomic update ensures that a reservation can only succeed if there is enough stock at the exact moment the write occurs, not at the moment the read occurred.

### Alternatives Considered

- **Pessimistic locking (`SELECT FOR UPDATE`).** The database locks the product row the moment it is read, preventing any other transaction from reading or writing it until the lock is released. Rejected because under high concurrency this creates a queue of blocked requests waiting for the lock — throughput degrades proportionally to the lock hold time, and a slow payment processing step (which happens after the inventory read) would hold the lock for the duration.

- **Application-level distributed lock in Redis.** A Redis key acts as a mutex: a service acquires the lock, does its work, and releases it. Rejected because it adds Redis as a hard dependency of the inventory write path — if Redis is unavailable, no inventory reservations can proceed. It also requires careful handling of lock expiry and crash recovery to avoid deadlocks.

### Consequences

- **Retry logic is required.** The caller must handle a zero-rowCount result and implement a retry loop with a small delay (and maximum retry count). This adds code and must be tested.
- **Slight increase in database round-trips** under high contention — a failed update triggers a re-read and re-try. Under normal load, conflicts are rare and the overhead is negligible.
- **Version number is observable.** The `version` column in the admin dashboard provides concrete evidence of concurrent activity — a product with version 247 has been updated 246 times, which is useful for monitoring and debugging.
- **Gains:** high throughput under concurrent load, no blocking, no external dependencies, guaranteed prevention of overselling.

---

## ADR-004: Redis for Both Rate Limiting and Inventory Cache

**Date:** 2026-06-08
**Status:** Accepted

### Context

Two separate requirements in EDOP called for fast, shared, in-memory storage:

1. **API Gateway rate limiting.** The gateway needs to count how many requests a given IP address has made in the last 60 seconds and reject traffic beyond the threshold. This counter must be shared across all API Gateway instances (if horizontally scaled) and must reset automatically.

2. **Inventory cache.** Reading the current stock level of a product is one of the most frequent database queries in the system. Under load, hitting PostgreSQL for every stock check is unnecessarily expensive. A short-lived cache of stock levels eliminates the majority of these reads.

Both requirements need sub-millisecond reads, atomic increment/decrement operations, and automatic expiry of stale data.

### Decision

**A single Redis instance** (running as Memurai on Windows at `localhost:6379`) serves both use cases. Key namespacing prevents any collision:

- Rate limiting keys: `rate_limit:{ip_address}` — set with a 60-second TTL via `INCR` + `EXPIRE`.
- Stock cache keys: `stock:{product_id}` — set with a 3600-second (1 hour) TTL, invalidated on every write.

Redis atomic operations handle concurrency in both cases:
- `INCR` on a rate limit key is atomic — no two requests can both see the counter before it is incremented.
- `DECRBY` / `INCRBY` on stock cache keys are atomic — cache updates do not race with each other.

### Reasons

- **Both workloads are lightweight and stateless.** Neither rate limiting nor stock caching requires complex data structures or large payloads. Both fit naturally into Redis's key-value model with TTL.

- **Key prefix namespacing eliminates collision risk.** `rate_limit:` and `stock:` are distinct prefixes. There is no scenario in which a rate limit key is confused with a cache key.

- **Atomic Redis commands prevent race conditions natively.** `INCR` is guaranteed to be atomic by the Redis single-threaded execution model. This means rate limiting requires no additional locking and no application-level synchronisation.

- **TTL-based automatic expiry.** Redis TTL handles the lifecycle of both data types: rate limit counters expire after 60 seconds (no manual cleanup needed), and stale stock cache entries expire after 1 hour even if the invalidation logic has a bug.

- **Operational simplicity.** One service to monitor, one connection pool to configure, one thing to restart if something goes wrong.

### Alternatives Considered

- **Two separate Redis instances** (one for rate limiting, one for caching). Would provide complete isolation between the two concerns and prevent one workload from impacting the other's memory. Rejected because the workloads are small, the risk of interference is negligible at EDOP's scale, and the operational cost of running and monitoring two instances outweighs the theoretical benefit.

- **In-process Node.js cache** (a `Map` in memory). No network round-trip, maximum speed. Rejected for two reasons: (a) the cache does not survive service restarts — a restarted Inventory Service would suffer a cold-start cache miss storm against PostgreSQL; (b) it cannot be shared across multiple instances of the same service if the service is horizontally scaled.

- **Memcached for caching + Redis for rate limiting.** Memcached is marginally faster for pure caching. Rejected because running two different cache technologies doubles operational complexity for a negligible performance gain, and Memcached lacks the atomic increment operations needed for rate limiting.

### Consequences

- **Shared failure domain.** If Redis becomes unavailable, both rate limiting and inventory caching fail simultaneously. The rate limiter is designed to **fail open** — if the Redis call errors, the request is allowed through and the failure is logged. The inventory cache degrades gracefully to direct PostgreSQL reads. Neither failure causes an outage.
- **Memory contention is possible** if one workload grows unexpectedly large (e.g., a burst of unique IPs creating many rate limit keys). In practice this is not a concern at EDOP's scale; a `maxmemory` policy can be configured as a safeguard.
- **Gains:** single connection pool, unified monitoring, simpler deployment, native atomic operations for both use cases.

---

## ADR-005: Raw pg Queries Instead of an ORM

**Date:** 2026-06-08
**Status:** Accepted

### Context

Every service in EDOP needs to read from and write to PostgreSQL. The two most common approaches in the Node.js ecosystem are:

1. **An ORM** (Sequelize, Prisma, TypeORM) — define models in JavaScript/TypeScript, and the ORM generates and executes SQL on your behalf.
2. **A query library** (pg, postgres.js) — write SQL directly, parameterize inputs, handle results yourself.

The choice has consequences for every database interaction in the system — migrations, optimistic locking, query visibility, and the learning value of the codebase.

### Decision

**Raw parameterized SQL using the `pg` library.** All database queries are written explicitly in SQL. Parameterized placeholders (`$1`, `$2`, etc.) are used for all user-supplied or variable values. There are no model classes, no generated queries, and no ORM-managed schema migrations.

Example of the pattern used throughout the codebase:

```js
const { rows } = await pool.query(
  'SELECT * FROM orders WHERE user_id = $1 AND status = $2',
  [userId, status]
);
```

The optimistic locking query (see ADR-003) is the clearest illustration of why this matters:

```sql
UPDATE inventory
SET    quantity = quantity - $1,
       version  = version + 1
WHERE  product_id = $2
  AND  version    = $3
  AND  quantity  >= $1
RETURNING *;
```

This query is explicit, auditable, and correct. Implementing the same behaviour through an ORM — particularly the conditional `WHERE version = $3` combined with `RETURNING *` — requires navigating ORM-specific optimistic locking APIs that differ between Sequelize versions and are poorly documented for edge cases.

### Reasons

- **Full transparency.** Every query the application sends to PostgreSQL is visible in the source code, exactly as written. There are no hidden queries, no N+1 problems lurking behind lazy-loaded associations, and no surprise `SELECT *` statements generated by model lookups.

- **Optimistic locking is straightforward.** The version-column locking strategy (ADR-003) requires a conditional `UPDATE ... WHERE version = $n` and checking `rowCount` on the result. In raw SQL this is two lines of obvious code. In Sequelize, implementing the same pattern requires understanding its `version` option, its internal locking hooks, and its error types — and the behaviour changed between Sequelize v5 and v6.

- **No abstraction overhead.** ORMs add a translation layer between JavaScript objects and SQL rows. For simple queries the overhead is immeasurable, but for complex queries (joins, window functions, CTEs) the ORM's query builder often cannot express the intent cleanly, forcing a fallback to raw SQL anyway. Using raw SQL from the start avoids this ceiling.

- **SQL injection prevention by design.** Parameterized queries (`$1`, `$2`) prevent SQL injection at the driver level — user input is never interpolated into the query string. This is the same guarantee an ORM provides, without the ORM.

- **Educational clarity.** EDOP is designed to demonstrate distributed systems patterns. Keeping the database layer transparent means a reader can see exactly what is happening at every level of the stack. An ORM abstracts away the very layer that matters most for understanding query performance and transaction semantics.

### Alternatives Considered

- **Sequelize.** A mature, widely-used ORM with support for associations, migrations, and model validation. Rejected because it generates SQL that is difficult to audit, its optimistic locking implementation has changed across versions, and its migration system adds a layer of tooling that obscures the underlying schema changes.

- **Prisma.** A modern, type-safe ORM with an excellent developer experience in TypeScript projects. Rejected for the same core reason — the generated SQL is not visible without enabling query logging, the optimistic locking story requires specific field naming conventions (`@updatedAt`), and the Prisma Client abstraction makes it harder to express the conditional update pattern that EDOP's inventory model requires.

- **Knex.js** (query builder, not full ORM). A query builder that generates SQL from a JavaScript DSL while remaining closer to raw SQL than a full ORM. A reasonable middle ground, but rejected because it adds a dependency and a DSL to learn without providing enough benefit over writing SQL directly in a project of this scope.

### Consequences

- **More SQL to write and maintain manually.** Schema changes require writing migration scripts by hand. There is no `sequelize-cli db:migrate` to generate boilerplate.
- **No automatic model validation.** Input validation must be handled explicitly in controllers or route handlers — the database layer does not enforce shape.
- **No automatic relationship management.** Joins and associations are written as explicit SQL. This is a feature (you see exactly what query runs) as much as it is a limitation.
- **Gains:** full control over every query, transparent optimistic locking, no abstraction ceiling for complex queries, SQL injection prevention by design, and a codebase where every database interaction is immediately readable without ORM knowledge.
