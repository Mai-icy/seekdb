// Copyright (c) 2026 OceanBase.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::{query, Config, Instance, ScalarValue, Session};
use crate::session::Reply;
use std::sync::Arc;

fn session(dir: &std::path::Path, reopen: bool) -> Session {
    let instance = if reopen { Instance::open_existing(dir) } else { Instance::open(dir) }.unwrap();
    let config = Config::open(&dir.join("etc/test.conf"), Default::default()).unwrap();
    Session::new(instance.main, Arc::new(config), || false, 1)
}

fn run(s: &mut Session, sql: &str) {
    query(s, sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
}

fn affected(s: &mut Session, sql: &str, tag: &str, count: u64) {
    let reply = s.query(sql.as_bytes(), None, false, |_, _, _| Ok(())).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    let Reply::Command(name, Some(n)) = reply else { panic!("{sql}") };
    assert_eq!((name, n), (tag, count), "{sql}");
}

fn ids(s: &mut Session, table: &str, expected: &[i32]) {
    let rows = query(s, &format!("SELECT id FROM {table} ORDER BY id")).unwrap();
    assert_eq!(rows, expected.iter().map(|&n| vec![ScalarValue::integer(n)]).collect::<Vec<_>>(), "{table}");
}

#[test]
fn also_projects_new_fields_and_keeps_the_input_count() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE orders(id INT PRIMARY KEY, amount INT DEFAULT 12)");
    run(&mut s, "CREATE TABLE logs(id INT PRIMARY KEY)");
    run(&mut s, "CREATE TABLE amounts(id INT PRIMARY KEY)");
    run(&mut s, "CREATE RULE log_insert AS ON INSERT TO orders DO ALSO INSERT INTO logs VALUES (NEW.id)");
    run(&mut s, "CREATE RULE log_amount AS ON INSERT TO orders DO INSERT INTO amounts SELECT NEW.amount");
    affected(&mut s, "INSERT INTO orders VALUES (1, 20), (2, DEFAULT)", "INSERT", 2);
    ids(&mut s, "orders", &[1, 2]);
    ids(&mut s, "logs", &[1, 2]);
    ids(&mut s, "amounts", &[12, 20]);
    run(&mut s, "DROP RULE log_amount ON orders");
    affected(&mut s, "INSERT INTO orders (id) SELECT 3", "INSERT", 1);
    ids(&mut s, "logs", &[1, 2, 3]);
    ids(&mut s, "amounts", &[12, 20]);
}

#[test]
fn nothing_suppresses_only_matching_commands_and_preserves_parameter_types() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE t(id INT PRIMARY KEY)");
    run(&mut s, "CREATE RULE skip AS ON INSERT TO t DO INSTEAD NOTHING");
    affected(&mut s, "INSERT INTO t VALUES (1)", "INSERT", 0);
    ids(&mut s, "t", &[]);
    let sql = b"INSERT INTO t VALUES ($1)";
    let metadata = s.describe_prepared(sql, &[]).unwrap();
    assert_eq!(metadata.parameters.len(), 1);
    assert!(metadata.parameters[0].is_some());
    run(&mut s, "DROP RULE skip ON t");
    run(&mut s, "INSERT INTO t VALUES (1)");
    run(&mut s, "CREATE RULE no_change AS ON UPDATE TO t DO INSTEAD NOTHING");
    run(&mut s, "CREATE RULE no_delete AS ON DELETE TO t DO INSTEAD NOTHING");
    affected(&mut s, "UPDATE t SET id = 2 WHERE id = 1", "UPDATE", 0);
    affected(&mut s, "DELETE FROM t", "DELETE", 0);
    ids(&mut s, "t", &[1]);
}

#[test]
fn merge_rejects_all_write_events_before_lowering_to_insert() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY)");
    run(&mut s, "CREATE TABLE dst(id INT PRIMARY KEY)");
    run(&mut s, "INSERT INTO src VALUES (1)");
    let merge = "MERGE INTO dst t USING src s ON t.id=s.id WHEN NOT MATCHED THEN INSERT VALUES (s.id)";
    for event in ["INSERT", "UPDATE", "DELETE"] {
        run(&mut s, &format!("CREATE RULE stop AS ON {event} TO dst DO INSTEAD NOTHING"));
        let err = query(&mut s, merge).unwrap_err();
        assert_eq!(crate::into_diagnostic(err).unwrap().state, sql_error::SqlState::FEATURE_NOT_SUPPORTED);
        run(&mut s, "DROP RULE stop ON dst");
    }
    ids(&mut s, "dst", &[]);
    affected(&mut s, merge, "MERGE", 1);
    ids(&mut s, "dst", &[1]);
}

#[test]
fn rule_products_are_recursive_and_atomic() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    for table in ["a", "b", "c"] {
        run(&mut s, &format!("CREATE TABLE {table}(id INT PRIMARY KEY)"));
    }
    run(&mut s, "INSERT INTO c VALUES (2)");
    run(&mut s, "CREATE RULE ab AS ON INSERT TO a DO ALSO INSERT INTO b SELECT NEW.*");
    run(&mut s, "CREATE RULE bc AS ON INSERT TO b DO ALSO INSERT INTO c VALUES (NEW.*)");
    let err = query(&mut s, "INSERT INTO a VALUES (1), (2)").unwrap_err();
    assert_eq!(crate::into_diagnostic(err).unwrap().state, sql_error::SqlState::UNIQUE_VIOLATION);
    ids(&mut s, "a", &[]);
    ids(&mut s, "b", &[]);
    ids(&mut s, "c", &[2]);
    run(&mut s, "CREATE RULE ca AS ON INSERT TO c DO INSTEAD INSERT INTO a SELECT NEW.*");
    let err = query(&mut s, "INSERT INTO a VALUES (3)").unwrap_err();
    assert_eq!(crate::into_diagnostic(err).unwrap().state, sql_error::SqlState::INVALID_OBJECT_DEFINITION);
    ids(&mut s, "a", &[]);
    run(&mut s, "DROP RULE ca ON c");
    affected(&mut s, "INSERT INTO a VALUES (4)", "INSERT", 1);
    ids(&mut s, "b", &[4]);
    ids(&mut s, "c", &[2, 4]);
}

#[test]
fn instead_survives_rename_restart_and_cascade() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut s = session(dir.path(), false);
        run(&mut s, "CREATE TABLE t(id INT PRIMARY KEY)");
        run(&mut s, "CREATE TABLE dest(id INT PRIMARY KEY)");
        run(&mut s, "CREATE RULE redirect AS ON INSERT TO t DO INSTEAD INSERT INTO dest SELECT NEW.*");
        run(&mut s, "ALTER TABLE dest RENAME TO sink");
        assert!(query(&mut s, "DROP TABLE sink").is_err());
    }
    let mut s = session(dir.path(), true);
    affected(&mut s, "INSERT INTO t VALUES (5)", "INSERT", 1);
    ids(&mut s, "t", &[]);
    ids(&mut s, "sink", &[5]);
    run(&mut s, "DROP TABLE sink CASCADE");
    affected(&mut s, "INSERT INTO t VALUES (6)", "INSERT", 1);
    ids(&mut s, "t", &[6]);
}

#[test]
fn existing_view_write_rules_still_route_rows() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE t(id INT PRIMARY KEY)");
    run(&mut s, "CREATE TABLE sink(id INT PRIMARY KEY)");
    run(&mut s, "CREATE VIEW v AS SELECT id FROM t");
    run(&mut s, "CREATE RULE redirect AS ON INSERT TO v DO INSTEAD INSERT INTO sink SELECT NEW.*");
    run(&mut s, "INSERT INTO v VALUES (7)");
    ids(&mut s, "t", &[]);
    ids(&mut s, "sink", &[7]);
    run(&mut s, "CREATE RULE audit AS ON UPDATE TO v DO ALSO INSERT INTO sink VALUES (NEW.*)");
    run(&mut s, "INSERT INTO t VALUES (1)");
    run(&mut s, "UPDATE v SET id=2 WHERE id=1");
    ids(&mut s, "sink", &[2, 7]);
}

#[test]
fn instead_view_binds_new_against_the_view_before_expanding_targets() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE t(id INT PRIMARY KEY, amount INT)");
    run(&mut s, "CREATE VIEW v AS SELECT id, amount FROM t");
    run(&mut s, "CREATE TABLE amounts(id INT PRIMARY KEY)");
    run(&mut s, "CREATE TABLE ids(id INT PRIMARY KEY)");
    run(&mut s, "CREATE RULE route_amount AS ON INSERT TO v DO INSTEAD INSERT INTO amounts SELECT NEW.amount");
    run(&mut s, "CREATE RULE route_id AS ON INSERT TO v DO INSTEAD INSERT INTO ids SELECT NEW.id");
    affected(&mut s, "INSERT INTO v(amount, id) VALUES (18, 8)", "INSERT", 1);
    ids(&mut s, "t", &[]);
    ids(&mut s, "amounts", &[18]);
    ids(&mut s, "ids", &[8]);
    run(&mut s, "CREATE RULE protect AS ON DELETE TO v DO INSTEAD NOTHING");
    run(&mut s, "INSERT INTO t VALUES (9, 19)");
    affected(&mut s, "DELETE FROM v", "DELETE", 0);
    ids(&mut s, "t", &[9]);
}

#[test]
fn named_target_columns_and_parameters_survive_projection() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY, n INT)");
    run(&mut s, "CREATE TABLE dst(id INT PRIMARY KEY, n INT, extra INT DEFAULT 42)");
    run(&mut s, "CREATE RULE send AS ON INSERT TO src DO INSTEAD INSERT INTO dst(n, id) VALUES (NEW.id, NEW.n)");
    run(&mut s, "ALTER TABLE src RENAME COLUMN n TO value_col");
    run(&mut s, "ALTER TABLE dst RENAME COLUMN n TO old_id");
    let sql = b"INSERT INTO src VALUES ($1, $2)";
    let metadata = s.describe_prepared(sql, &[]).unwrap();
    let values = [ScalarValue::integer(11), ScalarValue::integer(12)];
    let reply = s.query(sql, Some((&metadata, &values)), false, |_, _, _| Ok(())).unwrap();
    assert!(matches!(reply, Reply::Command("INSERT", Some(1))));
    ids(&mut s, "src", &[]);
    let rows = query(&mut s, "SELECT id, old_id, extra FROM dst").unwrap();
    assert_eq!(rows, vec![vec![ScalarValue::integer(12), ScalarValue::integer(11), ScalarValue::integer(42)]]);
}

#[test]
fn also_runs_with_instead_nothing_without_stealing_the_tag() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE t(id INT PRIMARY KEY)");
    run(&mut s, "CREATE TABLE sink(id INT PRIMARY KEY)");
    run(&mut s, "CREATE RULE keep_log AS ON INSERT TO t DO ALSO INSERT INTO sink SELECT NEW.*");
    run(&mut s, "CREATE RULE no_insert AS ON INSERT TO t DO INSTEAD NOTHING");
    affected(&mut s, "INSERT INTO t VALUES (4)", "INSERT", 0);
    ids(&mut s, "sink", &[4]);
    ids(&mut s, "t", &[]);
}

#[test]
fn caller_needs_source_access_but_rule_owner_authorizes_the_target() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE ROLE app_writer");
    run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY)");
    run(&mut s, "CREATE TABLE audit_log(id INT PRIMARY KEY)");
    run(&mut s, "CREATE RULE log_src AS ON INSERT TO src DO ALSO INSERT INTO audit_log SELECT NEW.*");
    run(&mut s, "SET ROLE app_writer");
    let err = query(&mut s, "INSERT INTO src VALUES (1)").unwrap_err();
    assert_eq!(crate::into_diagnostic(err).unwrap().state, sql_error::SqlState::INSUFFICIENT_PRIVILEGE);
    run(&mut s, "RESET ROLE");
    run(&mut s, "GRANT INSERT ON src TO app_writer");
    run(&mut s, "SET ROLE app_writer");
    let err = query(&mut s, "INSERT INTO audit_log VALUES (2)").unwrap_err();
    assert_eq!(crate::into_diagnostic(err).unwrap().state, sql_error::SqlState::INSUFFICIENT_PRIVILEGE);
    run(&mut s, "INSERT INTO src VALUES (3)");
    run(&mut s, "RESET ROLE");
    ids(&mut s, "audit_log", &[3]);
}

#[test]
fn cascade_on_a_new_reference_preserves_other_rules_and_survives_restart() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut s = session(dir.path(), false);
        run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY, n INT, m INT)");
        run(&mut s, "CREATE TABLE dst(id INT PRIMARY KEY)");
        run(&mut s, "CREATE RULE copy_n AS ON INSERT TO src DO ALSO INSERT INTO dst SELECT NEW.n");
        run(&mut s, "CREATE RULE copy_m AS ON INSERT TO src DO ALSO INSERT INTO dst SELECT NEW.m");
        run(&mut s, "ALTER TABLE src DROP COLUMN n CASCADE");
        run(&mut s, "INSERT INTO src VALUES (1, 5)");
        ids(&mut s, "dst", &[5]);
        run(&mut s, "ALTER TABLE src DROP COLUMN m CASCADE");
    }
    let mut s = session(dir.path(), true);
    run(&mut s, "INSERT INTO src VALUES (2)");
    ids(&mut s, "src", &[1, 2]);
    ids(&mut s, "dst", &[5]);
}

#[test]
fn rule_expressions_survive_rename_reopen_and_column_dependencies() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut s = session(dir.path(), false);
        run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY, n INT DEFAULT 10)");
        run(&mut s, "CREATE TABLE dst(id INT PRIMARY KEY, n INT)");
        run(&mut s, "CREATE RULE send AS ON INSERT TO src WHERE NEW.n > 1 DO ALSO INSERT INTO dst VALUES (NEW.id + 1, NEW.n * 2)");
        run(&mut s, "ALTER TABLE src RENAME COLUMN n TO value_col");
        run(&mut s, "ALTER TABLE dst RENAME COLUMN n TO doubled");
    }
    let mut s = session(dir.path(), true);
    run(&mut s, "INSERT INTO src VALUES (1, DEFAULT), (2, 1), (3, 7)");
    assert_eq!(query(&mut s, "SELECT id, doubled FROM dst ORDER BY id").unwrap(),
        vec![vec![ScalarValue::integer(2), ScalarValue::integer(20)], vec![ScalarValue::integer(4), ScalarValue::integer(14)]]);
    assert!(query(&mut s, "ALTER TABLE src DROP COLUMN value_col").is_err());
    run(&mut s, "ALTER TABLE src DROP COLUMN value_col CASCADE");
    run(&mut s, "INSERT INTO src VALUES (5)");
    ids(&mut s, "dst", &[2, 4]);
}

#[test]
fn conditional_instead_preserves_false_and_unknown_inputs() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY, n INT)");
    run(&mut s, "CREATE TABLE dst(id INT PRIMARY KEY)");
    run(&mut s, "CREATE RULE route AS ON INSERT TO src WHERE NEW.n > 0 DO INSTEAD INSERT INTO dst SELECT NEW.id");
    affected(&mut s, "INSERT INTO src VALUES (1, NULL), (2, 1), (3, -1)", "INSERT", 2);
    ids(&mut s, "src", &[1, 3]);
    ids(&mut s, "dst", &[2]);
    run(&mut s, "CREATE RULE protect AS ON DELETE TO src WHERE OLD.n < 0 DO INSTEAD NOTHING");
    affected(&mut s, "DELETE FROM src", "DELETE", 1);
    ids(&mut s, "src", &[3]);
}

#[test]
fn update_and_delete_read_matching_rows_and_distinguish_old_from_new() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY, n INT)");
    run(&mut s, "CREATE TABLE history(id INT PRIMARY KEY)");
    run(&mut s, "INSERT INTO src VALUES (1, 10), (2, 20), (3, 30)");
    run(&mut s, "CREATE RULE log_change AS ON UPDATE TO src WHERE NEW.n > OLD.n DO ALSO INSERT INTO history VALUES (OLD.n + NEW.n + NEW.id)");
    affected(&mut s, "UPDATE src SET n = n + 2 WHERE id < 3", "UPDATE", 2);
    ids(&mut s, "history", &[23, 44]);
    run(&mut s, "CREATE RULE log_drop AS ON DELETE TO src DO ALSO INSERT INTO history VALUES (OLD.n)");
    affected(&mut s, "DELETE FROM src WHERE id = 2", "DELETE", 1);
    ids(&mut s, "history", &[22, 23, 44]);
}

#[test]
fn multiple_actions_bind_target_columns_and_roll_back_together() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    for t in ["src", "dst", "other", "audit"] {
        run(&mut s, &format!("CREATE TABLE {t}(id INT PRIMARY KEY, n INT)"));
    }
    run(&mut s, "INSERT INTO dst VALUES (1, 10), (2, 20)");
    run(&mut s, "INSERT INTO other VALUES (1, 0), (2, 0)");
    run(&mut s, "CREATE RULE sync AS ON INSERT TO src DO ALSO (UPDATE dst SET n = n + NEW.n WHERE id = NEW.id; DELETE FROM other WHERE id = NEW.id; INSERT INTO audit VALUES (NEW.id, NEW.n);)");
    run(&mut s, "INSERT INTO audit VALUES (2, 999)");
    assert!(query(&mut s, "INSERT INTO src VALUES (2, 5)").is_err());
    ids(&mut s, "src", &[]);
    ids(&mut s, "other", &[1, 2]);
    run(&mut s, "INSERT INTO src VALUES (1, 7)");
    ids(&mut s, "other", &[2]);
    ids(&mut s, "audit", &[1, 2]);
    assert_eq!(query(&mut s, "SELECT n FROM dst ORDER BY id").unwrap(),
        vec![vec![ScalarValue::integer(17)], vec![ScalarValue::integer(20)]]);
}

#[test]
fn invalid_references_are_rejected_at_definition_time() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY)");
    run(&mut s, "CREATE TABLE dst(id INT PRIMARY KEY)");
    for (event, expr) in [("INSERT","OLD.id"), ("DELETE","NEW.id"), ("UPDATE","NEW.missing"), ("INSERT", "id")] {
        let sql = format!("CREATE RULE r AS ON {event} TO src DO ALSO INSERT INTO dst VALUES ({expr})");
        assert!(query(&mut s, &sql).is_err(), "{sql}");
    }
    assert!(query(&mut s, "CREATE RULE r AS ON INSERT TO src WHERE NEW.id DO INSTEAD NOTHING").is_err());
    run(&mut s, "INSERT INTO src VALUES (1)");
    ids(&mut s, "dst", &[]);
}

#[test]
fn view_instead_actions_write_back_to_the_base_without_false_recursion() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE base(id INT PRIMARY KEY, n INT)");
    run(&mut s, "CREATE TABLE audit(id INT PRIMARY KEY)");
    run(&mut s, "CREATE VIEW v AS SELECT n, id FROM base WHERE n > 0");
    run(&mut s, "CREATE RULE trace AS ON UPDATE TO base DO ALSO INSERT INTO audit VALUES (NEW.n)");
    run(&mut s, "CREATE RULE redirect AS ON UPDATE TO v DO INSTEAD UPDATE base SET n = NEW.n + 1 WHERE id = OLD.id");
    run(&mut s, "CREATE RULE remove_row AS ON DELETE TO v DO INSTEAD DELETE FROM base WHERE id = OLD.id");
    run(&mut s, "INSERT INTO base VALUES (1, 1), (2, -2)");
    affected(&mut s, "UPDATE v SET n = n + 5", "UPDATE", 1);
    ids(&mut s, "audit", &[7]);
    affected(&mut s, "DELETE FROM v", "DELETE", 1);
    ids(&mut s, "base", &[2]);
}

#[test]
fn qualified_update_routes_only_selected_rows_and_roundtrips_the_rule() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY, n INT)");
    run(&mut s, "CREATE TABLE dst(id INT PRIMARY KEY)");
    run(&mut s, "CREATE RULE redirect AS ON UPDATE TO src WHERE NEW.n > 10 DO INSTEAD (INSERT INTO dst VALUES (OLD.id); INSERT INTO dst VALUES (NEW.n + 10))");
    run(&mut s, "ALTER TABLE src RENAME COLUMN n TO amount");
    let rows = query(&mut s, "SELECT pg_get_ruledef(oid, true) FROM pg_rewrite WHERE rulename = 'redirect'").unwrap();
    let sql = std::str::from_utf8(rows[0][0].as_bytes().unwrap().unwrap()).unwrap();
    assert!(sql.contains("new.amount") && sql.contains("old.id") && sql.contains("WHERE"), "{sql}");
    run(&mut s, "DROP RULE redirect ON src");
    run(&mut s, sql);
    run(&mut s, "INSERT INTO src VALUES (1, 1), (2, 10), (3, 12)");
    affected(&mut s, "UPDATE src SET amount = amount + 1 WHERE id < 3", "UPDATE", 1);
    ids(&mut s, "dst", &[2, 21]);
    assert_eq!(query(&mut s, "SELECT amount FROM src ORDER BY id").unwrap(),
        vec![vec![ScalarValue::integer(2)], vec![ScalarValue::integer(10)], vec![ScalarValue::integer(12)]]);
}

#[test]
fn independent_action_runs_once_for_an_insert_select() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    for table in ["input", "src", "audit", "copied"] {
        run(&mut s, &format!("CREATE TABLE {table}(id INT PRIMARY KEY)"));
    }
    run(&mut s, "INSERT INTO input VALUES (1), (2)");
    run(&mut s, "CREATE RULE route AS ON INSERT TO src DO ALSO (INSERT INTO audit VALUES (42); INSERT INTO copied VALUES (NEW.id * 5))");
    affected(&mut s, "INSERT INTO src SELECT id FROM input", "INSERT", 2);
    ids(&mut s, "src", &[1, 2]);
    ids(&mut s, "audit", &[42]);
    ids(&mut s, "copied", &[5, 10]);
}

#[test]
fn prepared_update_observes_new_values_and_preserves_unnamed_parameter_slots() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY, n INT)");
    run(&mut s, "CREATE TABLE dst(id INT PRIMARY KEY, n INT)");
    run(&mut s, "INSERT INTO src VALUES (1, 2), (2, 4)");
    run(&mut s, "INSERT INTO dst VALUES (1, 9), (2, 7)");
    run(&mut s, "CREATE RULE sync AS ON UPDATE TO src WHERE NEW.n > OLD.n DO ALSO UPDATE dst SET n = n + NEW.n WHERE id = OLD.id");
    let sql = b"UPDATE src SET n = n + $1 WHERE id = $2";
    let metadata = s.describe_prepared(sql, &[]).unwrap();
    let params = [ScalarValue::integer(3), ScalarValue::integer(2)];
    let reply = s.query(sql, Some((&metadata, &params)), false, |_, _, _| Ok(())).unwrap();
    assert!(matches!(reply, Reply::Command("UPDATE", Some(1))));
    assert_eq!(query(&mut s, "SELECT n FROM dst ORDER BY id").unwrap(),
        vec![vec![ScalarValue::integer(9)], vec![ScalarValue::integer(14)]]);
}

#[test]
fn multirow_rule_expands_each_image_and_roundtrips_all_rows() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut s = session(dir.path(), false);
        run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY, n INT)");
        run(&mut s, "CREATE TABLE audit(k INT, n INT, tag INT, id INT DEFAULT 7)");
        run(&mut s, "INSERT INTO src VALUES (1, 5), (2, 8)");
        run(&mut s, "CREATE RULE log_changes AS ON UPDATE TO src DO ALSO
            INSERT INTO audit VALUES (OLD.*, 1, DEFAULT), (NEW.*, 2, DEFAULT)");
    }
    let mut s = session(dir.path(), true);
    affected(&mut s, "UPDATE src SET n = n + 10 WHERE id = 1", "UPDATE", 1);
    let rows = query(&mut s, "SELECT pg_get_ruledef(oid, true) FROM pg_rewrite WHERE rulename = 'log_changes'").unwrap();
    let sql = std::str::from_utf8(rows[0][0].as_bytes().unwrap().unwrap()).unwrap();
    run(&mut s, "DROP RULE log_changes ON src");
    run(&mut s, sql);
    affected(&mut s, "UPDATE src SET n = n + 10 WHERE id = 2", "UPDATE", 1);
    let actual = query(&mut s, "SELECT k, n, tag, id FROM audit ORDER BY k, tag").unwrap();
    let expected = [[1, 5, 1, 7], [1, 15, 2, 7], [2, 8, 1, 7], [2, 18, 2, 7]]
        .map(|row| row.map(ScalarValue::integer).to_vec());
    assert_eq!(actual, expected);
}

#[test]
fn rule_actions_use_the_same_target_aliases_and_defaults_as_direct_writes() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY, n INT)");
    for table in ["direct", "dst"] {
        run(&mut s, &format!("CREATE TABLE {table}(id INT PRIMARY KEY DEFAULT 10, n INT DEFAULT 12)"));
        run(&mut s, &format!("INSERT INTO {table} VALUES (1, 3), (2, 4), (3, 5)"));
    }
    run(&mut s, "UPDATE direct AS d SET n = d.n + 4 WHERE d.id = 1");
    run(&mut s, "DELETE FROM direct AS d WHERE d.id = 2");
    run(&mut s, "INSERT INTO direct DEFAULT VALUES");
    run(&mut s, "CREATE RULE sync AS ON INSERT TO src DO ALSO (
        UPDATE dst AS d SET n = d.n + NEW.n WHERE d.id = NEW.id;
        DELETE FROM dst AS d WHERE d.id = NEW.id + 1;
        INSERT INTO dst DEFAULT VALUES)");
    run(&mut s, "INSERT INTO src VALUES (1, 4)");
    ids(&mut s, "dst", &[1, 3, 10]);
    assert_eq!(query(&mut s, "SELECT id, n FROM dst ORDER BY id").unwrap(),
               query(&mut s, "SELECT id, n FROM direct ORDER BY id").unwrap());
}

#[test]
fn event_images_are_qualified_read_only_and_local_to_each_rule() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY, n INT)");
    run(&mut s, "CREATE TABLE dst(id INT PRIMARY KEY, n INT)");
    for action in [
        "UPDATE dst SET NEW.n = 5",
        "UPDATE dst SET n = 5, n = NEW.n",
        "UPDATE dst SET n = OLD.n",
        "INSERT INTO dst VALUES (NEW.*), (OLD.*)",
        "INSERT INTO dst VALUES (NEW.*), (5)",
    ] {
        let sql = format!("CREATE RULE r AS ON INSERT TO src DO ALSO {action}");
        assert!(query(&mut s, &sql).is_err(), "{sql}");
    }
    run(&mut s, "CREATE RULE r AS ON INSERT TO src WHERE NEW.n IS NULL DO ALSO
        INSERT INTO dst SELECT NEW.id, 8 AS n");
    assert!(query(&mut s, "INSERT INTO dst VALUES (NEW.id, 1)").is_err());
    run(&mut s, "INSERT INTO src VALUES (1, NULL), (2, 2)");
    ids(&mut s, "dst", &[1]);
}

#[test]
fn subscripted_rule_assignments_keep_their_order_after_deparsing() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY, n INT)");
    run(&mut s, "CREATE TABLE dst(id INT PRIMARY KEY, a INT[])");
    run(&mut s, "INSERT INTO dst VALUES (1, ARRAY[0, 0]), (2, ARRAY[0, 0])");
    run(&mut s, "UPDATE dst SET a[1] = 7, a[2] = 8 WHERE id = 1");
    run(&mut s, "CREATE RULE edit AS ON INSERT TO src DO ALSO
        UPDATE dst SET a[1] = NEW.n, a[NEW.id] = NEW.n + 1 WHERE id = NEW.id");
    let rows = query(&mut s, "SELECT pg_get_ruledef(oid, true) FROM pg_rewrite WHERE rulename = 'edit'").unwrap();
    let sql = std::str::from_utf8(rows[0][0].as_bytes().unwrap().unwrap()).unwrap();
    run(&mut s, "DROP RULE edit ON src");
    run(&mut s, sql);
    run(&mut s, "INSERT INTO src VALUES (2, 7)");
    let rows = query(&mut s, "SELECT a FROM dst ORDER BY id").unwrap();
    assert_eq!(rows[0], rows[1]);
}

#[test]
fn boolean_assignments_and_where_types_match_direct_writes() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY)");
    run(&mut s, "CREATE TABLE dst(id INT PRIMARY KEY, positive BOOL)");
    for action in ["UPDATE dst SET positive = true WHERE id", "DELETE FROM dst WHERE id"] {
        let rule = format!("CREATE RULE bad AS ON INSERT TO src DO ALSO {action}");
        for sql in [action, rule.as_str()] {
            let error = query(&mut s, sql).unwrap_err();
            assert_eq!(error.downcast_ref::<sql_error::Diagnostic>().unwrap().state,
                       sql_error::SqlState::DATATYPE_MISMATCH);
        }
    }
    run(&mut s, "INSERT INTO dst VALUES (1, 1 > 0)");
    run(&mut s, "CREATE RULE sign AS ON INSERT TO src DO ALSO INSERT INTO dst VALUES (NEW.id, NEW.id > 0)");
    run(&mut s, "INSERT INTO src VALUES (-1), (2)");
    let sql = b"DELETE FROM dst WHERE $1";
    let metadata = s.describe_prepared(sql, &[]).unwrap();
    let values = [ScalarValue::boolean(false)];
    let reply = s.query(sql, Some((&metadata, &values)), false, |_, _, _| Ok(())).unwrap();
    assert!(matches!(reply, Reply::Command("DELETE", Some(0))));
    let rows = query(&mut s, "SELECT id FROM dst WHERE positive ORDER BY id").unwrap();
    assert_eq!(rows, vec![vec![ScalarValue::integer(1)], vec![ScalarValue::integer(2)]]);
}

#[test]
fn replace_preserves_oid_and_switches_event_and_dependencies_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    let oid_query = "SELECT oid FROM pg_rewrite WHERE rulename = 'route'";
    let oid;
    {
        let mut s = session(dir.path(), false);
        run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY, n INT, m INT)");
        run(&mut s, "CREATE TABLE first_log(id INT PRIMARY KEY)");
        run(&mut s, "CREATE TABLE second_log(id INT PRIMARY KEY)");
        run(&mut s, "CREATE OR REPLACE RULE route AS ON INSERT TO src DO ALSO
            INSERT INTO first_log VALUES (NEW.n)");
        oid = query(&mut s, oid_query).unwrap();
        assert_eq!(oid.len(), 1);
        run(&mut s, "INSERT INTO src VALUES (1, 10, 20)");
        ids(&mut s, "first_log", &[10]);
        run(&mut s, "CREATE OR REPLACE RULE route AS ON DELETE TO src WHERE OLD.m > 0
            DO INSTEAD INSERT INTO second_log VALUES (OLD.m)");
        assert_eq!(query(&mut s, oid_query).unwrap(), oid);
        run(&mut s, "DROP TABLE first_log");
        run(&mut s, "ALTER TABLE src DROP COLUMN n");
        assert!(query(&mut s, "DROP TABLE second_log").is_err());
        assert!(query(&mut s, "ALTER TABLE src DROP COLUMN m").is_err());
    }
    let mut s = session(dir.path(), true);
    assert_eq!(query(&mut s, oid_query).unwrap(), oid);
    run(&mut s, "INSERT INTO src VALUES (2, -1)");
    run(&mut s, "DELETE FROM src");
    ids(&mut s, "src", &[1]);
    ids(&mut s, "second_log", &[20]);
}

#[test]
fn failed_and_rolled_back_replacements_keep_the_original_rule() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY)");
    run(&mut s, "CREATE TABLE dst(id INT PRIMARY KEY)");
    run(&mut s, "CREATE RULE route AS ON INSERT TO src DO INSTEAD INSERT INTO dst VALUES (NEW.id)");
    let err = query(&mut s, "CREATE RULE route AS ON INSERT TO src DO INSTEAD NOTHING").unwrap_err();
    assert_eq!(crate::into_diagnostic(err).unwrap().state, sql_error::SqlState::DUPLICATE_OBJECT);
    assert!(query(&mut s, "CREATE OR REPLACE RULE route AS ON INSERT TO src DO INSTEAD
        INSERT INTO dst VALUES (NEW.missing)").is_err());
    run(&mut s, "INSERT INTO src VALUES (1)");
    run(&mut s, "BEGIN");
    run(&mut s, "CREATE OR REPLACE RULE route AS ON INSERT TO src DO INSTEAD NOTHING");
    run(&mut s, "INSERT INTO src VALUES (2)");
    ids(&mut s, "dst", &[1]);
    run(&mut s, "ROLLBACK");
    run(&mut s, "INSERT INTO src VALUES (3)");
    ids(&mut s, "src", &[]);
    ids(&mut s, "dst", &[1, 3]);
    assert!(query(&mut s, "DROP TABLE dst").is_err());
}

#[test]
fn drop_if_exists_only_skips_missing_objects_and_reports_the_right_name() {
    use sql_error::SqlState;
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY)");
    run(&mut s, "CREATE RULE stop AS ON INSERT TO src DO INSTEAD NOTHING");
    run(&mut s, "DROP RULE IF EXISTS stop ON src");
    assert_eq!(s.drain_notices().count(), 0);
    run(&mut s, "INSERT INTO src VALUES (1)");
    ids(&mut s, "src", &[1]);
    for (owner, label, state) in [
        ("src", r#"rule "stop" for relation "src""#, SqlState::UNDEFINED_OBJECT),
        ("absent", r#"relation "absent""#, SqlState::UNDEFINED_TABLE),
        ("no_schema.absent", r#"schema "no_schema""#, SqlState::INVALID_SCHEMA_NAME),
    ] {
        let err = query(&mut s, &format!("DROP RULE stop ON {owner}")).unwrap_err();
        assert_eq!(crate::into_diagnostic(err).unwrap().state, state);
        run(&mut s, &format!("DROP RULE IF EXISTS stop ON {owner}"));
        let notices: Vec<_> = s.drain_notices().map(|n| (n.severity, n.message)).collect();
        assert_eq!(notices, [("NOTICE", format!("{label} does not exist, skipping"))]);
    }
    run(&mut s, "CREATE ROLE visitor");
    run(&mut s, "SET ROLE visitor");
    let err = query(&mut s, "DROP RULE IF EXISTS stop ON src").unwrap_err();
    assert_eq!(crate::into_diagnostic(err).unwrap().state, SqlState::INSUFFICIENT_PRIVILEGE);
}

#[test]
fn replace_cannot_overwrite_a_views_select_rule() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY)");
    run(&mut s, "INSERT INTO src VALUES (1)");
    run(&mut s, "CREATE VIEW v AS SELECT id FROM src");
    let err = query(&mut s, r#"CREATE OR REPLACE RULE "_RETURN" AS ON INSERT TO v DO INSTEAD NOTHING"#).unwrap_err();
    assert_eq!(crate::into_diagnostic(err).unwrap().state, sql_error::SqlState::INVALID_OBJECT_DEFINITION);
    assert!(query(&mut s, r#"DROP RULE IF EXISTS "_RETURN" ON v"#).is_err());
    ids(&mut s, "v", &[1]);
    run(&mut s, "CREATE OR REPLACE VIEW v AS SELECT id + 1 AS id FROM src");
    ids(&mut s, "v", &[2]);
}

#[test]
fn prepared_insert_in_another_session_tracks_replacement_and_drop() {
    let dir = tempfile::tempdir().unwrap();
    let db = Instance::open(dir.path()).unwrap();
    let config = Arc::new(Config::open(&dir.path().join("etc/test.conf"), Default::default()).unwrap());
    let mut owner = Session::new(db.main.clone(), config.clone(), || false, 1);
    let mut writer = Session::new(db.main, config, || false, 2);
    run(&mut owner, "CREATE TABLE src(id INT PRIMARY KEY)");
    run(&mut owner, "CREATE TABLE dst(id INT PRIMARY KEY)");
    run(&mut owner, "CREATE OR REPLACE RULE route AS ON INSERT TO src DO INSTEAD
        INSERT INTO dst VALUES (NEW.id + 10)");
    let sql = b"INSERT INTO src VALUES ($1)";
    let metadata = writer.describe_prepared(sql, &[]).unwrap();
    let mut insert = |id| {
        let values = [ScalarValue::integer(id)];
        writer.query(sql, Some((&metadata, &values)), false, |_, _, _| Ok(())).unwrap();
    };
    insert(1);
    run(&mut owner, "CREATE OR REPLACE RULE route AS ON INSERT TO src DO INSTEAD
        INSERT INTO dst VALUES (NEW.id + 100)");
    insert(2);
    run(&mut owner, "DROP RULE IF EXISTS route ON src");
    insert(3);
    ids(&mut owner, "dst", &[11, 102]);
    ids(&mut owner, "src", &[3]);
}

#[test]
fn insert_from_view_rewrites_the_source_and_fires_the_stored_rule() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut s = session(dir.path(), false);
        run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY)");
        run(&mut s, "INSERT INTO src VALUES (1), (2), (3)");
        run(&mut s, "CREATE VIEW active AS SELECT id FROM src WHERE id > 1");
        run(&mut s, "CREATE TABLE dest(id INT PRIMARY KEY)");
        run(&mut s, "CREATE TABLE history(id INT PRIMARY KEY)");
        run(&mut s, "CREATE RULE log_insert AS ON INSERT TO dest WHERE NEW.id > 2 DO ALSO INSERT INTO history VALUES (NEW.id)");
    }
    let mut s = session(dir.path(), true);
    affected(&mut s, "INSERT INTO dest SELECT id FROM active", "INSERT", 2);
    ids(&mut s, "dest", &[2, 3]);
    ids(&mut s, "history", &[3]);
}

#[test]
fn alter_rule_preserves_identity_and_controls_firing_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut s = session(dir.path(), false);
        run(&mut s, "CREATE TABLE events(id INT PRIMARY KEY)");
        run(&mut s, "CREATE TABLE logs(id INT PRIMARY KEY)");
        run(&mut s, "CREATE RULE audit AS ON INSERT TO events DO ALSO INSERT INTO logs VALUES (NEW.id)");
        let original = query(&mut s, "SELECT oid FROM pg_rewrite WHERE rulename = 'audit'").unwrap();
        run(&mut s, "ALTER RULE audit ON events RENAME TO trace");
        assert_eq!(query(&mut s, "SELECT oid FROM pg_rewrite WHERE rulename = 'trace'").unwrap(), original);
        run(&mut s, "ALTER TABLE events DISABLE RULE trace");
        run(&mut s, "INSERT INTO events VALUES (1)");
        run(&mut s, "ALTER TABLE events ENABLE ALWAYS RULE trace");
        run(&mut s, "INSERT INTO events VALUES (2)");
        run(&mut s, "ALTER TABLE events ENABLE REPLICA RULE trace");
    }
    let mut s = session(dir.path(), true);
    run(&mut s, "INSERT INTO events VALUES (3)");
    run(&mut s, "ALTER TABLE events ENABLE RULE trace");
    run(&mut s, "INSERT INTO events VALUES (4)");
    ids(&mut s, "logs", &[2, 4]);
    run(&mut s, "DROP RULE trace ON events CASCADE");
    run(&mut s, "DROP RULE IF EXISTS trace ON events RESTRICT");
}

#[test]
fn select_rule_replaces_only_an_existing_view_without_changing_its_shape() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY)");
    run(&mut s, "INSERT INTO src VALUES (1),(2)");
    run(&mut s, "CREATE VIEW v AS SELECT id FROM src");
    run(&mut s, r#"CREATE OR REPLACE RULE "_RETURN" AS ON SELECT TO v DO INSTEAD SELECT id FROM src WHERE id > 1"#);
    ids(&mut s, "v", &[2]);
    for sql in [
        r#"ALTER RULE "_RETURN" ON v RENAME TO other"#,
        r#"ALTER TABLE v DISABLE RULE "_RETURN""#,
        r#"DROP RULE "_RETURN" ON v CASCADE"#,
        r#"CREATE OR REPLACE RULE "_RETURN" AS ON SELECT TO src DO INSTEAD SELECT 1 AS id"#,
        r#"CREATE OR REPLACE RULE "_RETURN" AS ON SELECT TO v DO INSTEAD SELECT id, id AS n FROM src"#,
    ] {
        assert!(query(&mut s, sql).is_err(), "{sql}");
    }
    ids(&mut s, "v", &[2]);
}

#[test]
fn rule_query_sources_keep_scope_dependencies_and_row_counts() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut s = session(dir.path(), false);
        run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY, n INT)");
        run(&mut s, "CREATE TABLE lookup(id INT PRIMARY KEY, n INT)");
        run(&mut s, "INSERT INTO lookup VALUES (1,10),(2,20)");
        run(&mut s, "CREATE TABLE dst(id INT PRIMARY KEY, n INT)");
        run(&mut s, "CREATE RULE r AS ON INSERT TO src DO ALSO INSERT INTO dst SELECT NEW.id, l.n + NEW.n FROM lookup l WHERE l.id = NEW.id");
        run(&mut s, "ALTER TABLE lookup RENAME TO prices");
        assert!(query(&mut s, "DROP TABLE prices").is_err());
    }
    let mut s = session(dir.path(), true);
    affected(&mut s, "INSERT INTO src VALUES (1,2),(3,4)", "INSERT", 2);
    ids(&mut s, "dst", &[1]);
    assert_eq!(query(&mut s, "SELECT n FROM dst").unwrap(), vec![vec![ScalarValue::integer(12)]]);
    run(&mut s, "SELECT pg_get_ruledef(oid, true) FROM pg_rewrite WHERE rulename = 'r'");
    run(&mut s, "CREATE OR REPLACE RULE r AS ON INSERT TO src DO INSTEAD INSERT INTO dst SELECT NEW.* WHERE NEW.n > 0");
    affected(&mut s, "INSERT INTO src VALUES (4,0),(5,8)", "INSERT", 1);
    ids(&mut s, "dst", &[1,5]);
}

#[test]
fn query_action_reads_a_view_and_routes_to_an_updatable_view() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE events(id INT PRIMARY KEY)");
    run(&mut s, "CREATE TABLE numbers(id INT PRIMARY KEY)");
    run(&mut s, "INSERT INTO numbers VALUES (1),(2),(3)");
    run(&mut s, "CREATE VIEW active AS SELECT id FROM numbers WHERE id > 1");
    run(&mut s, "CREATE TABLE logs(id INT PRIMARY KEY, n INT DEFAULT 7)");
    run(&mut s, "CREATE VIEW output_log AS SELECT id AS k FROM logs");
    run(&mut s, "CREATE RULE r AS ON INSERT TO events DO ALSO INSERT INTO output_log SELECT id FROM active");
    affected(&mut s, "INSERT INTO events VALUES (1),(2)", "INSERT", 2);
    ids(&mut s, "logs", &[2,3]);
    run(&mut s, "SELECT pg_get_ruledef(oid, true) FROM pg_rewrite WHERE rulename='r'");
    run(&mut s, "CREATE OR REPLACE RULE r AS ON DELETE TO events DO ALSO DELETE FROM ONLY logs WHERE id = OLD.id");
    affected(&mut s, "DELETE FROM events", "DELETE", 2);
    ids(&mut s, "logs", &[3]);
}

#[test]
fn query_action_uses_both_images_after_view_mapping() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY, n INT)");
    run(&mut s, "INSERT INTO src VALUES (1,5),(2,4)");
    run(&mut s, "CREATE VIEW input_view AS SELECT n, id FROM src");
    run(&mut s, "CREATE TABLE changes(id INT PRIMARY KEY)");
    run(&mut s, "CREATE RULE r AS ON UPDATE TO input_view DO ALSO INSERT INTO changes SELECT OLD.n + NEW.n WHERE NEW.id = 1");
    affected(&mut s, "UPDATE input_view SET n = n + 2", "UPDATE", 2);
    ids(&mut s, "changes", &[12]);
}

#[test]
fn auxiliary_reads_run_in_order_and_failure_rolls_back_the_event() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY)");
    run(&mut s, "CREATE TABLE dst(id INT PRIMARY KEY)");
    run(&mut s, "CREATE RULE r AS ON INSERT TO src DO ALSO (INSERT INTO dst VALUES (NEW.id); SELECT 12 / NEW.id; VALUES (1), (2))");
    affected(&mut s, "INSERT INTO src VALUES (1),(2)", "INSERT", 2);
    assert!(query(&mut s, "INSERT INTO src VALUES (3),(0)").is_err());
    ids(&mut s, "src", &[1,2]);
    ids(&mut s, "dst", &[1,2]);
    run(&mut s, "SELECT pg_get_ruledef(oid, true) FROM pg_rewrite WHERE rulename='r'");
}

#[test]
fn returning_uses_stored_rows_and_the_replacement_projection() {
    let dir = tempfile::tempdir().unwrap();
    let ints = |values: &[i32]| values.iter().copied().map(ScalarValue::integer).collect::<Vec<_>>();
    {
        let mut s = session(dir.path(), false);
        run(&mut s, "CREATE TABLE sink(id INT PRIMARY KEY, n INT DEFAULT 9)");
        let rows = query(&mut s, "INSERT INTO sink(id) VALUES (1),(2) RETURNING *").unwrap();
        assert_eq!(rows, vec![ints(&[1,9]), ints(&[2,9])]);
        assert_eq!(query(&mut s, "UPDATE sink SET n = n+1 WHERE id=1 RETURNING n, id").unwrap(), vec![ints(&[10,1])]);
        assert_eq!(query(&mut s, "DELETE FROM sink WHERE id=2 RETURNING n").unwrap(), vec![ints(&[9])]);
        run(&mut s, "CREATE VIEW v AS SELECT id, n FROM sink");
        run(&mut s, "CREATE RULE r AS ON INSERT TO v DO INSTEAD INSERT INTO sink AS out_row(id) VALUES (NEW.id) RETURNING out_row.id, out_row.n + 1");
        run(&mut s, "ALTER TABLE sink RENAME COLUMN n TO amount");
    }
    let mut s = session(dir.path(), true);
    let sql = b"INSERT INTO v(id) VALUES ($1) RETURNING n + 2 AS result, id";
    let metadata = s.describe_prepared(sql, &[]).unwrap();
    assert_eq!(metadata.columns.len(), 2);
    let values = ints(&[3]);
    let mut rows = Vec::new();
    let reply = s.query(sql, Some((&metadata, &values)), false, |_, batch, _| { rows.extend(batch); Ok(()) }).unwrap();
    assert!(matches!(reply, Reply::Command("INSERT", Some(1))));
    assert_eq!(rows, vec![ints(&[12,3])]);
    run(&mut s, "SELECT pg_get_ruledef(oid, true) FROM pg_rewrite WHERE rulename='r'");
    assert!(query(&mut s, "CREATE RULE more AS ON INSERT TO v DO INSTEAD INSERT INTO sink VALUES (NEW.*) RETURNING *").is_err());
    assert!(query(&mut s, "CREATE RULE also_rule AS ON INSERT TO v DO ALSO INSERT INTO sink VALUES (NEW.*) RETURNING *").is_err());
    run(&mut s, "CREATE OR REPLACE RULE r AS ON INSERT TO v DO INSTEAD NOTHING");
    assert!(query(&mut s, "INSERT INTO v(id) VALUES (4) RETURNING *").is_err());
    ids(&mut s, "sink", &[1,3]);
}

#[test]
fn returning_rejects_unauthorized_columns_and_rolls_back_expression_errors() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE dst(id INT PRIMARY KEY, secret INT DEFAULT 7)");
    run(&mut s, "CREATE ROLE writer");
    run(&mut s, "GRANT INSERT ON dst TO writer");
    run(&mut s, "GRANT SELECT(id) ON dst TO writer");
    run(&mut s, "SET ROLE writer");
    assert!(query(&mut s, "INSERT INTO dst(id) VALUES (1) RETURNING secret").is_err());
    let rows = query(&mut s, "INSERT INTO dst(id) VALUES (2) RETURNING id").unwrap();
    assert_eq!(rows, vec![vec![ScalarValue::integer(2)]]);
    run(&mut s, "RESET ROLE");
    assert!(query(&mut s, "INSERT INTO dst(id) VALUES (3),(0) RETURNING 10 / id").is_err());
    ids(&mut s, "dst", &[2]);
}

#[test]
fn rule_modes_obey_transaction_local_replication_role() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id INT PRIMARY KEY)");
    run(&mut s, "CREATE TABLE dst(id INT PRIMARY KEY)");
    run(&mut s, "CREATE RULE r AS ON INSERT TO src DO INSTEAD INSERT INTO dst VALUES (NEW.id)");
    run(&mut s, "BEGIN");
    run(&mut s, "SET LOCAL session_replication_role = replica");
    run(&mut s, "INSERT INTO src VALUES (1)");
    run(&mut s, "ALTER TABLE src ENABLE REPLICA RULE r");
    run(&mut s, "INSERT INTO src VALUES (2)");
    run(&mut s, "COMMIT");
    run(&mut s, "INSERT INTO src VALUES (3)");
    ids(&mut s, "src", &[1,3]);
    ids(&mut s, "dst", &[2]);
    run(&mut s, "CREATE ROLE ordinary");
    run(&mut s, "SET ROLE ordinary");
    for sql in ["SET session_replication_role = replica", "SELECT set_config('session_replication_role','replica',false)"] {
        let err = query(&mut s, sql).unwrap_err();
        assert_eq!(crate::into_diagnostic(err).unwrap().state, sql_error::SqlState::INSUFFICIENT_PRIVILEGE);
    }
}

#[test]
fn notify_is_transactional_and_not_per_row() {
    let dir = tempfile::tempdir().unwrap();
    let instance = Instance::open(dir.path()).unwrap();
    let config = Arc::new(Config::open(&dir.path().join("etc/test.conf"), Default::default()).unwrap());
    let mut s = Session::new(instance.main.clone(), config.clone(), || false, 1);
    let mut listener = Session::new(instance.main, config, || false, 2);
    run(&mut listener, "LISTEN changes");
    run(&mut s, "CREATE TABLE t(id INT PRIMARY KEY)");
    run(&mut s, "CREATE RULE n AS ON DELETE TO t DO ALSO NOTIFY changes, 'deleted'");
    run(&mut s, "BEGIN");
    run(&mut s, "DELETE FROM t");
    run(&mut s, "NOTIFY changes, 'deleted'");
    run(&mut s, "SAVEPOINT p");
    run(&mut s, "NOTIFY changes, 'later'");
    run(&mut s, "ROLLBACK TO p");
    assert!(listener.drain_notifications().is_empty());
    run(&mut s, "COMMIT");
    let result = listener.drain_notifications();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].payload, "deleted");
    run(&mut s, "BEGIN");
    run(&mut s, "DELETE FROM t");
    run(&mut s, "ROLLBACK");
    assert!(listener.drain_notifications().is_empty());
    run(&mut listener, "UNLISTEN *");
    run(&mut s, "DELETE FROM t");
    assert!(listener.drain_notifications().is_empty());
}

#[test]
fn joined_rule_writes_use_one_match_per_key_and_keep_correlated_images() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut s = session(dir.path(), false);
        run(&mut s, "CREATE TABLE src(id int PRIMARY KEY, n int)");
        run(&mut s, "CREATE TABLE dst(id int PRIMARY KEY, n int)");
        run(&mut s, "CREATE TABLE lookup(k int, n int)");
        run(&mut s, "INSERT INTO lookup VALUES (1, 10), (1, 10)");
        run(&mut s, "INSERT INTO dst VALUES (1, 2), (2, 4)");
        run(&mut s, "CREATE RULE bump AS ON INSERT TO src DO ALSO UPDATE dst d SET n=d.n+l.n+NEW.n FROM lookup l WHERE l.k=d.id AND d.id=NEW.id");
        run(&mut s, "CREATE RULE remove_row AS ON DELETE TO src DO ALSO DELETE FROM dst d USING lookup l WHERE l.k=d.id AND d.id=OLD.id");
        run(&mut s, "ALTER TABLE lookup RENAME TO increments");
    }
    let mut s = session(dir.path(), true);
    affected(&mut s, "INSERT INTO src VALUES (1, 3), (2, 3)", "INSERT", 2);
    assert_eq!(query(&mut s, "SELECT n FROM dst ORDER BY id").unwrap(),
        vec![vec![ScalarValue::integer(15)], vec![ScalarValue::integer(4)]]);
    for name in ["bump", "remove_row"] {
        let rows = query(&mut s, &format!("SELECT pg_get_ruledef(oid,true) FROM pg_rewrite WHERE rulename = '{name}'")).unwrap();
        let sql = std::str::from_utf8(rows[0][0].as_bytes().unwrap().unwrap()).unwrap();
        run(&mut s, &format!("DROP RULE {name} ON src"));
        run(&mut s, sql);
    }
    affected(&mut s, "DELETE FROM src", "DELETE", 2);
    ids(&mut s, "dst", &[2]);
}

#[test]
fn rule_insert_can_use_a_read_only_cte() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id int PRIMARY KEY)");
    run(&mut s, "CREATE TABLE dst(id int PRIMARY KEY)");
    run(&mut s, "CREATE RULE r AS ON INSERT TO src DO ALSO WITH x AS (SELECT 7 AS n) INSERT INTO dst SELECT x.n + NEW.id FROM x");
    run(&mut s, "INSERT INTO src VALUES (2)");
    ids(&mut s, "dst", &[9]);
}

#[test]
fn rule_identity_overrides_preserve_or_generate_the_key() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id int PRIMARY KEY)");
    run(&mut s, "CREATE TABLE dst(id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY)");
    run(&mut s, "CREATE RULE r AS ON INSERT TO src DO ALSO INSERT INTO dst(id) OVERRIDING USER VALUE VALUES (NEW.id)");
    run(&mut s, "INSERT INTO src VALUES (10)");
    run(&mut s, "CREATE OR REPLACE RULE r AS ON INSERT TO src DO ALSO INSERT INTO dst(id) OVERRIDING SYSTEM VALUE VALUES (NEW.id)");
    run(&mut s, "INSERT INTO src VALUES (20)");
    ids(&mut s, "dst", &[1, 20]);
}

#[test]
fn new_array_image_applies_subscripts_to_old_in_assignment_order() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id int PRIMARY KEY, a int[])");
    run(&mut s, "CREATE TABLE history(id int PRIMARY KEY, a int[])");
    run(&mut s, "INSERT INTO src VALUES (1, ARRAY[2,3])");
    run(&mut s, "CREATE RULE audit AS ON UPDATE TO src WHERE NEW.a[2] > OLD.a[2] DO ALSO INSERT INTO history VALUES (NEW.*)");
    run(&mut s, "UPDATE src SET a[1]=9, a[2]=a[1]+4, a[4]=7 WHERE id=1");
    let rows = query(&mut s, "SELECT a FROM history").unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows, query(&mut s, "SELECT a FROM src").unwrap());
    assert_eq!(query(&mut s, "SELECT a[2] FROM history").unwrap(), vec![vec![ScalarValue::integer(6)]]);
}

#[test]
fn joined_event_fires_rules_once_per_target_and_returns_the_changed_row() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id int PRIMARY KEY, n int)");
    run(&mut s, "CREATE TABLE lookup(k int, n int)");
    run(&mut s, "CREATE TABLE history(id int PRIMARY KEY, n int)");
    run(&mut s, "INSERT INTO src VALUES (1,2), (2,4)");
    run(&mut s, "INSERT INTO lookup VALUES (1,10), (1,10)");
    run(&mut s, "CREATE RULE r AS ON UPDATE TO src DO ALSO INSERT INTO history VALUES (NEW.id, NEW.n-OLD.n)");
    let rows = query(&mut s, "UPDATE src s SET n=s.n+l.n FROM lookup l WHERE s.id=l.k RETURNING n").unwrap();
    assert_eq!(rows, vec![vec![ScalarValue::integer(12)]]);
    assert_eq!(query(&mut s, "SELECT n FROM history").unwrap(), vec![vec![ScalarValue::integer(10)]]);
    run(&mut s, "CREATE RULE d AS ON DELETE TO src DO ALSO DELETE FROM history WHERE id=OLD.id");
    affected(&mut s, "DELETE FROM src USING lookup l WHERE src.id=l.k", "DELETE", 1);
    ids(&mut s, "src", &[2]);
    ids(&mut s, "history", &[]);
}

#[test]
fn multiassignment_rule_returns_event_images_and_destination_columns() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id int PRIMARY KEY, n int)");
    run(&mut s, "CREATE TABLE dst(id int PRIMARY KEY, a int[], n int)");
    run(&mut s, "INSERT INTO src VALUES (1, 6)");
    run(&mut s, "INSERT INTO dst VALUES (1, ARRAY[0], 0)");
    run(&mut s, "CREATE RULE r AS ON UPDATE TO src DO INSTEAD UPDATE dst d SET (a[1], n) = (SELECT OLD.n, NEW.n+10) WHERE d.id=NEW.id RETURNING NEW.*");
    let rows = query(&mut s, "UPDATE src SET n=n+1 RETURNING id,n").unwrap();
    assert_eq!(rows, vec![vec![ScalarValue::integer(1), ScalarValue::integer(7)]]);
    assert_eq!(query(&mut s, "SELECT a[1],n FROM dst").unwrap(), vec![vec![ScalarValue::integer(6), ScalarValue::integer(17)]]);
    run(&mut s, "CREATE OR REPLACE RULE r AS ON UPDATE TO src DO INSTEAD UPDATE dst d SET (a[1], n) = (OLD.n, NEW.n+10) WHERE d.id=NEW.id RETURNING OLD.id,d.n");
    assert_eq!(query(&mut s, "UPDATE src SET n=8 RETURNING n").unwrap(), vec![vec![ScalarValue::integer(18)]]);
    assert!(query(&mut s, "UPDATE src SET (id,n)=(1)").is_err());
}

#[test]
fn pg_rules_lists_disabled_rules_with_current_names_and_excludes_view_selects() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), false);
    run(&mut s, "CREATE TABLE src(id int PRIMARY KEY)");
    run(&mut s, "CREATE VIEW v AS SELECT id FROM src");
    run(&mut s, "CREATE RULE quiet AS ON INSERT TO src DO INSTEAD NOTHING");
    run(&mut s, "ALTER TABLE src DISABLE RULE quiet");
    run(&mut s, "ALTER RULE quiet ON src RENAME TO muted");
    run(&mut s, "ALTER TABLE src RENAME TO events");
    let rows = query(&mut s, "SELECT definition FROM pg_catalog.pg_rules WHERE schemaname='public' AND tablename='events' AND rulename='muted'").unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows, query(&mut s, "SELECT pg_get_ruledef(oid) FROM pg_rewrite WHERE rulename='muted'").unwrap());
    assert!(query(&mut s, "SELECT rulename FROM pg_rules WHERE tablename='v'").unwrap().is_empty());
    run(&mut s, "DROP RULE muted ON events");
    assert!(query(&mut s, "SELECT rulename FROM pg_rules WHERE tablename='events'").unwrap().is_empty());
}

#[test]
fn do_nothing_ignores_only_the_named_primary_key_and_skips_returning() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut s = session(dir.path(), false);
        run(&mut s, "CREATE TABLE src(id int PRIMARY KEY, n int)");
        run(&mut s, "CREATE TABLE dst(id int PRIMARY KEY, n int UNIQUE)");
        run(&mut s, "INSERT INTO dst VALUES (1,10)");
        run(&mut s, "CREATE RULE r AS ON INSERT TO src DO INSTEAD INSERT INTO dst VALUES (NEW.*) ON CONFLICT (id) DO NOTHING RETURNING *");
        run(&mut s, "ALTER TABLE dst RENAME COLUMN id TO k");
    }
    let mut s = session(dir.path(), true);
    let rows = query(&mut s, "INSERT INTO src VALUES (1,11), (2,20), (2,21) RETURNING id,n").unwrap();
    assert_eq!(rows, vec![vec![ScalarValue::integer(2), ScalarValue::integer(20)]]);
    affected(&mut s, "INSERT INTO src VALUES (1,30)", "INSERT", 0);
    assert!(query(&mut s, "INSERT INTO src VALUES (3,30), (4,10)").is_err());
    assert!(query(&mut s, "INSERT INTO dst VALUES (5,10) ON CONFLICT (n) DO NOTHING").is_err());
    let rows = query(&mut s, "SELECT definition FROM pg_rules WHERE rulename='r'").unwrap();
    assert!(std::str::from_utf8(rows[0][0].as_bytes().unwrap().unwrap()).unwrap().contains("ON CONFLICT (k) DO NOTHING"));
    assert_eq!(query(&mut s, "SELECT n FROM dst ORDER BY k").unwrap(),
        vec![vec![ScalarValue::integer(10)], vec![ScalarValue::integer(20)]]);
}
