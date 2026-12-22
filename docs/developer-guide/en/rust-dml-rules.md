# Rewrite rules in the Rust SQL server (experimental)

A rule can add a write or replace the original write on a table or view.
The rewriter expands matching rules before planning. The original write and
its actions share the statement's transaction. An error in an action rolls
back the other writes in that statement.

## Example

Log both versions of a row when its amount increases.

```sql
CREATE TABLE orders (id int PRIMARY KEY, amount int);
CREATE TABLE history (id int, amount int);
INSERT INTO orders VALUES (1, 100);

CREATE OR REPLACE RULE audit_update AS
ON UPDATE TO orders WHERE NEW.amount > OLD.amount
DO ALSO INSERT INTO history VALUES (OLD.*), (NEW.*);

UPDATE orders SET amount = 130 WHERE id = 1;
UPDATE orders SET amount = 90 WHERE id = 1;
SELECT id, amount FROM history ORDER BY amount;

DROP RULE IF EXISTS audit_update ON orders;
```

The query returns `(1, 100)` and `(1, 130)`. Both updates change the order.
Only the first update satisfies the rule condition.

## Supported PostgreSQL syntax

| Clause | Supported behavior |
| --- | --- |
| `CREATE [OR REPLACE] RULE name AS ON event TO relation` | Define a rule on an ordinary table or a view. Rule names are local to that relation. |
| `ON INSERT` | Read `NEW.column`. |
| `ON UPDATE` | Read `OLD.column` and `NEW.column`. |
| `ON DELETE` | Read `OLD.column`. |
| `WHERE condition` | Actions run when the boolean condition is true. False and null preserve the original write, including for conditional `INSTEAD` rules. |
| `DO [ALSO] action` | Keep the original write and add the action. |
| `DO INSTEAD action` | Replace the matching write. Use `DO INSTEAD NOTHING` to suppress it. |
| `DO [ALSO \| INSTEAD] (action; action; ...)` | Run multiple actions. The final semicolon inside the parentheses is optional. |
| `DROP RULE [IF EXISTS] name ON relation [CASCADE \| RESTRICT]` | Drop a user rule. Missing objects produce a notice with `IF EXISTS`. |
| `ALTER RULE name ON relation RENAME TO new_name` | Preserve the rule OID and its dependencies. |
| `ALTER TABLE t ENABLE [ALWAYS \| REPLICA] RULE name` | Choose which sessions fire the rule. |
| `ALTER TABLE t DISABLE RULE name` | Skip the rule until it is enabled again. |

The default mode fires in `origin` and `local` sessions. A replica rule fires
only in `replica` sessions. An always rule fires in all three. Changing
`session_replication_role` requires superuser privileges.

## Actions

* Use `INSERT` with `VALUES`, `DEFAULT VALUES`, or a query. A query can read
  tables and views, apply a filter, join inputs, or use a read-only CTE.
  Inserts support identity overrides. `ON CONFLICT (key) DO NOTHING`
  accepts a single explicit primary key on a base table without active
  insert rules. Skipped rows contribute neither a count nor a result row.
  Violations of other unique constraints abort the statement.
* Use `UPDATE` or `DELETE` against a table or an updatable view. For
  `UPDATE ... FROM` and `DELETE ... USING`, the target must be a base table
  with a visible primary key and no descendants. The read projects the
  target key and new values. Only the first match for a key is applied per
  input execution. Avoid ambiguous matches.
* A standalone `SELECT` or `VALUES` executes in action order. Its rows are
  discarded. Errors abort the statement.
* A `NOTIFY channel [, 'payload']` action runs once per statement, even
  when no rows match. `LISTEN`, `UNLISTEN` and notification delivery take
  effect at commit. Rollback to a savepoint discards later operations.
  Identical channel and payload pairs are delivered once per transaction.

Qualify event columns as `OLD.column` or `NEW.column`. Row wildcards expand
in visible column order. Array element changes use the old row to evaluate
all subscripts and values. Actions independent of both event images and the
rule condition execute once per statement.

An unconditional `INSTEAD` rule can provide one `RETURNING` list matching
the event relation's visible columns in number, order and type. The caller
can project a subset or compute expressions over those columns.

```sql
CREATE TABLE amounts (id int PRIMARY KEY, total int DEFAULT 10);
CREATE VIEW pending AS SELECT id, total FROM amounts;
CREATE RULE route AS ON INSERT TO pending DO INSTEAD
    INSERT INTO amounts AS a (id) VALUES (NEW.id)
    RETURNING a.id, a.total + 1;
INSERT INTO pending (id) VALUES (1) RETURNING id, total;
```

The caller receives `(1, 11)`. The stored row is `(1, 10)`. The rule uses
the value assigned by the destination's default.

## Statement representation

The binder produces a [`query::BoundStatement`](../../../rust/query/src/write.rs)
for a query, insert, update, delete or notification. The binder resolves pending write
diagnostics before handing the statement to the SQL layer.
[`Rewriter::rewrite`](../../../rust/rewrite/src/statement.rs) takes one bound
statement and returns a list of bound statements in execution order. A query
produces one expanded query. A write can produce no statements, one statement
or several. A query-backed action retains its bound source and typed output
references. The SQL layer converts event references into execution parameters
and plans the read and the write separately. Notification products are staged
with the statement's transactional effects.

A stored action uses a catalog OID as its write target. During rewrite the
target carries resolved table metadata, rules and the information needed to
report the affected row count. The catalog stores no execution handles.
The columns of `pg_rewrite` and the encoding of view definitions are unchanged.
The `ev_action` payload for custom DML rules now encodes a list of bound
statements. Recreate custom DML rules from earlier development builds.

## Replacement and dependencies

A plain `CREATE RULE` fails on a duplicate name. `CREATE OR REPLACE RULE`
creates a missing rule or changes the event, condition, mode and actions of
the existing rule. Replacement preserves its `pg_rewrite.oid` and updates
dependencies in the same transaction. Rolling back restores the previous
definition. To inspect a stored definition, use `pg_get_ruledef(oid, true)`
on the matching `pg_rewrite` row or query `pg_rules`.

```sql
SELECT schemaname, tablename, rulename, definition
FROM pg_catalog.pg_rules
WHERE schemaname = 'public'
ORDER BY tablename, rulename;
```

The view includes disabled DML rules and excludes view definitions.
The name `"_RETURN"` is reserved for the view definition. To replace an
existing view definition with the same output shape, use `CREATE OR REPLACE VIEW` or
`CREATE OR REPLACE RULE "_RETURN" AS ON SELECT TO v DO INSTEAD SELECT ...`.
The select rule cannot be dropped, disabled or renamed independently.

## Limits

* This experiment does not implement arbitrary select rules, data-modifying
  CTEs, `ON CONFLICT DO UPDATE` or `MERGE` actions. The server rejects
  `MERGE` on a target with an enabled write rule and rejects recursive
  rewrite cycles.
* Query expressions and subqueries are limited to what the native binder,
  stored query codec and execution engine support. A correlated query action
  is evaluated per event image. This can differ from a single set-based
  query for aggregates, limits or volatile expressions.
* Joined updates exclude array element targets and `DEFAULT`. Multi-column
  assignment accepts a row or a simple scalar `SELECT` projection.
* `RETURNING` supports row expressions. Subqueries, grouped queries and
  inherited writes across multiple physical tables are excluded. The server
  buffers result rows until the statement succeeds.
* `NEW` is derived from the input assignments and column defaults. It
  cannot expose a sequence-generated identity before the actual insert.
  Use destination columns in a rule's `RETURNING` list for generated values.
* Notifications are process-local and delivered at a command boundary.
  Idle sockets are not actively awakened. There is no durable delivery queue.

## Verification

Run `cargo test --offline -p sql --lib session::tests::rewrite::` from the
repository root. The [session tests](../../../rust/sql/src/session/tests/rewrite.rs)
cover execution, dependency changes, rollback, restart and diagnostics.
The [extended_rewrite pgtest](../../../tests/pgtest/cases/ddl/t/extended_rewrite.test)
exercises the server protocol, persistence and result rows.
[rule_queries](../../../tests/pgtest/cases/ddl/t/rule_queries.test) covers
joined actions and primary key conflicts.
The upstream [rules.sql](../../../tests/pg_regress/upstream/regress/sql/rules.sql)
and [drop_if_exists.sql](../../../tests/pg_regress/upstream/regress/sql/drop_if_exists.sql)
include the replacement and conditional drop examples.
