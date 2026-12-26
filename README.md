# Sluice

Sluice keeps the load on your database steady. Services never write to MySQL directly. They push each write
as a command onto a Redis stream, and Sluice drains that stream into MySQL at a rate you control.

```
 service A ─┐                               ┌──────────────┐
 service B ─┼─ XADD sluice:writes ─▶ Redis ─▶│    Sluice    │─▶ MySQL  (≤ rate.opsPerSecond)
 service C ─┘                               │ read → pace → │
                                            │ write → ack   │──▶ sluice:writes:dlq (failed commands)
                                            └──────────────┘
```

## Command format

Each stream entry carries one JSON command in the field `cmd`:

| op       | needs           | SQL                                                    |
|----------|-----------------|--------------------------------------------------------|
| `insert` | `data`          | `INSERT INTO t (...) VALUES (...)`                     |
| `upsert` | `data`          | `INSERT ... ON DUPLICATE KEY UPDATE ...`               |
| `update` | `data`, `where` | `UPDATE t SET ... WHERE a = ? AND b = ?`               |
| `delete` | `where`         | `DELETE FROM t WHERE a = ? AND ...`                    |

```bash
redis-cli XADD sluice:writes '*' cmd '{"table":"orders","op":"insert","data":{"id":1,"amount":"99.50"}}'
redis-cli XADD sluice:writes '*' cmd '{"table":"orders","op":"update","data":{"status":"PAID"},"where":{"id":1}}'
```

Rules:
- Table and column names must match `[A-Za-z_][A-Za-z0-9_]*`. Values are always bound as parameters, never put into the SQL text.
- `update` and `delete` must have a `where`, so a command can't touch a whole table by accident.
- `where` only supports equality checks joined with AND. A `null` value becomes `IS NULL`.
- Nested JSON objects and arrays are stored as JSON text. Decimals are kept exact.
- Use `tables.allow` to limit which tables Sluice may write to.

Producer example in Java (Jedis):

```java
jedis.xadd("sluice:writes", XAddParams.xAddParams().maxLen(5_000_000).approximateTrimming(),
        Map.of("cmd", "{\"table\":\"orders\",\"op\":\"insert\",\"data\":{\"id\":1,\"amount\":\"99.50\"}}"));
```

## How draining works

1. Sluice reads up to `batch.size` new entries with `XREADGROUP` as part of a consumer group.
2. It waits on the rate limiter, so it applies at most `rate.opsPerSecond` commands per second.
3. It writes the whole batch in **one transaction**. Back-to-back inserts into the same table with the same columns are merged into a single multi-row `INSERT`.
4. Only after the commit does it `XACK` the entries (and `XDEL` them if `ack.delete=true`).

When something fails:

| Situation                                  | What Sluice does                                                              |
|--------------------------------------------|-------------------------------------------------------------------------------|
| Bad payload (bad JSON, unknown op, ...)    | Moves it to the dead-letter stream right away                                  |
| Batch fails because of the data            | Retries each command alone, so one bad row doesn't hold up the rest           |
| A single command keeps failing             | Leaves it pending, reclaims it after `reclaim.minIdleMs`, and dead-letters it after `retry.maxDeliveries` attempts |
| MySQL or Redis down, deadlock, lock timeout | Acks nothing and counts no attempts; backs off (up to `backoff.maxMs`) and retries |
| Sluice crashes or restarts                 | Resumes its own pending entries on start. Other instances reclaim them after `reclaim.minIdleMs` |

Each command is written **at least once**. After a crash between the commit and the ack, the same command can be
applied a second time. Prefer `upsert`, or inserts with a primary key, so a repeat does no harm.

**Ordering:** a single instance applies commands in stream order, except that a failed command can be retried
after commands that came behind it. With several instances, order across instances is not guaranteed. If ordering
per entity matters, run one instance per stream, or split writes into separate streams by key.

Dead-lettered entries keep their original fields and add `sluice_error`, `sluice_original_id`,
`sluice_deliveries` and `sluice_failed_at`. Inspect them with `redis-cli XRANGE sluice:writes:dlq - +`.

## Configuration

Defaults are in `src/main/resources/sluice.properties`. You can override them in two ways:
- an external file: `-Dsluice.config=/path/sluice.properties` or `SLUICE_CONFIG=/path`
- environment variables: `SLUICE_` + the key in upper case with dots replaced by `_`, for example `SLUICE_RATE_OPSPERSECOND=300` or `SLUICE_MYSQL_PASSWORD=...`

The main settings for tuning load:
- `rate.opsPerSecond`: the write ceiling **per instance**. The total load is this number times the number of instances.
- `batch.size`: how many commands go into one transaction. Bigger batches mean fewer round trips but longer transactions.
- `mysql.poolSize`: the drain loop runs on one thread, so a small pool is enough.

Give each instance a stable `stream.consumer` name, so that after a restart it picks up its own pending work right away.

## Build & run

Requires Java 21 and Maven, or just Docker.

```bash
mvn package                 # runs tests, builds target/sluice.jar
java -jar target/sluice.jar

# or the full local setup (Redis + MySQL 8.4 + Sluice, sample `orders` table):
docker compose up --build
```
