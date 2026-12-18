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
