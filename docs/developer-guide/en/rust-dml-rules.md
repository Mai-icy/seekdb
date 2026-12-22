# DML rewrite rules in the Rust SQL server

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
| `DROP RULE [IF EXISTS] name ON relation` | A missing rule, relation or schema raises an error unless `IF EXISTS` requests a notice. Permission and dependency errors still propagate. |

Actions support single-table `UPDATE` and `DELETE`, single-row and multi-row
`INSERT ... VALUES`, `INSERT ... DEFAULT VALUES`, and a bare projection such
as `INSERT INTO history SELECT NEW.*`. An insert row can mix expressions with
`OLD.*` or `NEW.*`. The images are read-only and require qualification.
An unconditional action that references neither image runs once per statement.
A rule can redirect writes from a view to a table. Its actions cannot write
to another view.

## Statement representation

The binder produces a [`query::BoundStatement`](../../../rust/query/src/write.rs)
for a query, insert, update or delete. The binder resolves pending write
diagnostics before handing the statement to the SQL layer.
[`Rewriter::rewrite`](../../../rust/rewrite/src/statement.rs) takes one bound
statement and returns a list of bound statements in execution order. A query
produces one expanded query. A write can produce no statements, one statement
or several. The SQL layer sends each result to the appropriate planner.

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
on the matching `pg_rewrite` row. The name `"_RETURN"` is reserved for the
view definition. Use `CREATE OR REPLACE VIEW` to change that definition.

## Limits

- User-defined `ON SELECT` rules, standalone `SELECT`, `VALUES` and `NOTIFY`
  actions, and `DROP RULE ... CASCADE` or explicit `RESTRICT` are unsupported.
- Rule actions cannot use a query plan as an insert source, including
  `INSERT ... SELECT ... FROM` or a filtered `SELECT`. An ordinary
  `INSERT ... SELECT ... FROM` can still fire a rule.
- Actions do not support `UPDATE ... FROM`, `DELETE ... USING`, `WITH`,
  `RETURNING`, `ONLY` or identity overrides.
- A rule cannot read the resulting `NEW` array for a source assignment
  that changes an individual array element. An action can itself assign
  array elements.
- The server rejects recursive rule cycles and `MERGE` on a target with
  DML rules.

## Verification

Run `cargo test --offline -p sql --lib session::tests::rewrite::` from the
repository root. The [session tests](../../../rust/sql/src/session/tests/rewrite.rs)
cover execution, dependency changes, rollback, restart and diagnostics.
The upstream [rules.sql](../../../tests/pg_regress/upstream/regress/sql/rules.sql)
and [drop_if_exists.sql](../../../tests/pg_regress/upstream/regress/sql/drop_if_exists.sql)
include the replacement and conditional drop examples.
