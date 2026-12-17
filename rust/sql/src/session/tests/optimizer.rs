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
use std::sync::Arc;

fn with_tables(test: impl FnOnce(&mut Session)) {
    let dir = tempfile::tempdir().unwrap();
    let instance = Instance::open(dir.path()).unwrap();
    let config =
        Arc::new(Config::open(&dir.path().join("etc/test.conf"), Default::default()).unwrap());
    let mut session = Session::new(instance.main.clone(), config, || false, 1);
    for sql in [
        "CREATE TABLE buyers(id INT PRIMARY KEY, region INT)",
        "CREATE TABLE orders(id INT PRIMARY KEY, region INT, buyer INT)",
        "CREATE INDEX orders_buyer ON orders(buyer)",
        "INSERT INTO buyers VALUES(1,8),(2,9),(3,7)",
        "INSERT INTO orders VALUES(1,8,1),(2,8,1),(3,9,1),(4,NULL,1),(5,9,2),(6,8,NULL)",
    ] {
        query(&mut session, sql).unwrap();
    }
    test(&mut session);
}

fn explain(session: &mut Session, sql: &str) -> String {
    let parsed = super::super::parse(sql.as_bytes(), session.compile_settings()).unwrap();
    let crate::Statement::Select { query: source, .. } = parsed.classify().ok().unwrap() else {
        panic!("expected SELECT")
    };
    let access = session.read_access().unwrap();
    let plan =
        super::super::compile_read(&access, source, crate::catalog::Parameters::Simple).unwrap();
    plan.explain_extended(|_| b"t", |_| b"idx")
}

fn check(session: &mut Session, sql: &str, expected: &[i32]) {
    let rows = query(session, sql).unwrap_or_else(|e| panic!("{sql} failed: {e:?}"));
    assert_eq!(
        rows,
        expected
            .iter()
            .map(|&n| vec![ScalarValue::integer(n)])
            .collect::<Vec<_>>(),
        "{sql}"
    );
}

#[test]
fn integer_key_conditions_restrict_scans() {
    with_tables(|s| {
        for (condition, expected, path) in [
            ("id = 1 + 2 * 2", &[5][..], "PRIMARY KEY LOOKUP"),
            (
                "1 < id AND 6 > id AND id >= 3",
                &[3, 4, 5],
                "PRIMARY KEY RANGE SCAN",
            ),
            ("id > 5", &[6], "PRIMARY KEY RANGE SCAN"),
            ("id < 2", &[1], "PRIMARY KEY RANGE SCAN"),
            ("id > 4 AND id < 3", &[], "PRIMARY KEY RANGE SCAN"),
            (
                "id BETWEEN 1 AND 5 AND id > 3",
                &[4, 5],
                "PRIMARY KEY RANGE SCAN",
            ),
        ] {
            let sql = format!("SELECT id FROM orders WHERE {condition} ORDER BY id");
            let plan = explain(s, &sql);
            assert!(plan.contains(path), "{sql}\n{plan}");
            check(s, &sql, expected);
        }
    });
}

#[test]
fn sort_elision_requires_a_single_row() {
    with_tables(|s| {
        let single = "SELECT buyer FROM orders WHERE id=2 ORDER BY region DESC";
        let plan = explain(s, single);
        assert!(!plan.contains("Sort"), "{plan}");
        check(s, single, &[1]);
        let multi = "SELECT id FROM orders WHERE buyer=1 ORDER BY id DESC LIMIT 2";
        assert!(explain(s, multi).contains("Sort"));
        check(s, multi, &[4, 3]);
    });
}

#[test]
fn inner_join_uses_the_indexed_key_in_either_order() {
    with_tables(|s| {
        for on in [
            "b.region=o.region AND b.id=o.buyer",
            "o.buyer=b.id AND o.region=b.region",
        ] {
            let sql = format!(
                "SELECT o.id FROM buyers b JOIN orders o ON {on} WHERE b.id=1 ORDER BY o.id"
            );
            let plan = explain(s, &sql);
            assert!(
                plan.contains("INDEX PROBE") && plan.contains("PRIMARY KEY LOOKUP"),
                "{plan}"
            );
            check(s, &sql, &[1, 2]);
        }
        check(
            s,
            "SELECT b.id FROM buyers b LEFT JOIN orders o ON b.id=o.buyer WHERE o.id IS NULL",
            &[3],
        );
    });
}
