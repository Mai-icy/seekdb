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

pub(super) fn explain(session: &mut Session, sql: &str) -> String {
    let parsed = super::super::parse(sql.as_bytes(), session.compile_settings()).unwrap();
    let crate::Statement::Select { query: source, .. } = parsed.classify().ok().unwrap() else {
        panic!("expected SELECT")
    };
    let access = session.read_access().unwrap();
    let plan =
        super::super::compile_read(&access, source, crate::catalog::Parameters::Simple).unwrap();
    let bindings = access.bindings.borrow();
    plan.explain_extended(
        |id| {
            bindings
                .iter()
                .find(|b| b.table.version() == id.version)
                .map_or(&b"virtual"[..], |b| b.table.name.as_bytes())
        },
        |oid| {
            bindings
                .iter()
                .flat_map(|b| b.table.indexes())
                .find(|i| i.oid == *oid)
                .map_or(&b"idx"[..], |i| i.name.as_slice())
        },
    )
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
        let exact = "SELECT id FROM orders WHERE id > 3 AND id < 5 ORDER BY buyer DESC";
        let plan = explain(s, exact);
        assert!(
            plan.contains("PRIMARY KEY LOOKUP") && !plan.contains("Sort"),
            "{plan}"
        );
        check(s, exact, &[4]);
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
        // Both tables have a local id column. A filter on the inner key
        // must never be applied to the driving scan.
        check(
            s,
            "SELECT b.id FROM buyers b JOIN orders o ON b.id=o.buyer WHERE o.id=5",
            &[2],
        );
        check(
            s,
            "SELECT b.id FROM buyers b LEFT JOIN orders o ON b.id=o.buyer WHERE o.id IS NULL",
            &[3],
        );
    });
}

#[test]
fn unique_equality_beats_a_non_unique_probe_and_a_broad_primary_range() {
    with_tables(|s| {
        for sql in [
            "CREATE TABLE items(id INT PRIMARY KEY, grp INT, code INT)",
            "CREATE INDEX items_grp ON items(grp)",
            "CREATE UNIQUE INDEX items_code ON items(code)",
            "INSERT INTO items VALUES (1,1,10),(2,1,11),(3,2,12)",
        ] {
            query(s, sql).unwrap();
        }
        for condition in [
            "grp=1 AND code=11",
            "code=11 AND grp=1",
            "id BETWEEN 1 AND 10000 AND code=11",
        ] {
            let sql = format!("SELECT id FROM items WHERE {condition}");
            let plan = explain(s, &sql);
            assert!(plan.contains("items_code"), "{sql}\n{plan}");
            check(s, &sql, &[2]);
        }
        check(s, "SELECT id FROM items WHERE grp=2 AND code=11", &[]);
        let point = "SELECT id FROM items WHERE id=2 AND code=11";
        assert!(explain(s, point).contains("PRIMARY KEY LOOKUP"));
        check(s, point, &[2]);
    });
}

#[test]
fn strict_bounds_at_integer_limits_keep_the_residual() {
    with_tables(|s| {
        query(s, "CREATE TABLE edges(id BIGINT PRIMARY KEY, v INT)").unwrap();
        query(
            s,
            "INSERT INTO edges VALUES (-9223372036854775808,1),(0,2),(9223372036854775807,3)",
        )
        .unwrap();
        check(s, "SELECT v FROM edges WHERE id > 9223372036854775807", &[]);
        check(
            s,
            "SELECT v FROM edges WHERE id < -9223372036854775808",
            &[],
        );
        check(
            s,
            "SELECT v FROM edges WHERE id > -9223372036854775808 AND id < 9223372036854775807",
            &[2],
        );
    });
}

#[test]
fn analyze_changes_scan_cost_without_changing_results() {
    with_tables(|s| {
        let sql = "SELECT id FROM orders WHERE buyer=2";
        assert!(explain(s, sql).contains("orders_buyer"));
        query(s, "ANALYZE orders").unwrap();
        let tiny = explain(s, sql);
        assert!(tiny.contains("TABLE SCAN"), "{tiny}");
        check(s, sql, &[5]);
        query(s, "SET enable_seqscan = off").unwrap();
        assert!(explain(s, sql).contains("orders_buyer"));
        query(s, "SET enable_seqscan = on").unwrap();
        let rows = (7..=128)
            .map(|i| format!("({i},8,1)"))
            .collect::<Vec<_>>()
            .join(",");
        query(s, &format!("INSERT INTO orders VALUES {rows}")).unwrap();
        query(s, "ANALYZE orders").unwrap();
        let large = explain(s, sql);
        assert!(large.contains("orders_buyer"), "{large}");
        check(s, sql, &[5]);
        let narrow = "SELECT id FROM orders WHERE buyer=2 AND id BETWEEN 4 AND 6";
        assert!(explain(s, narrow).contains("PRIMARY KEY RANGE SCAN"));
        check(s, narrow, &[5]);
    });
}

#[test]
fn inner_join_can_start_from_the_last_table() {
    with_tables(|s| {
        let sql = "SELECT b.id FROM buyers b JOIN orders o ON b.id=o.buyer WHERE o.id=5";
        let plan = explain(s, sql);
        assert!(
            plan.contains("PRIMARY KEY LOOKUP") && !plan.contains("INDEX PROBE"),
            "{plan}"
        );
        check(s, sql, &[2]);
        query(s, "CREATE TABLE shipments(id INT PRIMARY KEY, item INT)").unwrap();
        query(s, "INSERT INTO shipments VALUES (11,5),(12,2),(13,6)").unwrap();
        let sql = "SELECT b.id,o.id,s.id FROM buyers b JOIN orders o ON b.id=o.buyer JOIN shipments s ON o.id=s.item WHERE s.id=11 AND o.region=9 ORDER BY b.region";
        let plan = explain(s, sql);
        assert!(plan.contains("PRIMARY KEY LOOKUP"), "{plan}");
        assert_eq!(
            query(s, sql).unwrap(),
            [vec![
                ScalarValue::integer(2),
                ScalarValue::integer(5),
                ScalarValue::integer(11)
            ]]
        );
        check(s, "SELECT b.id FROM buyers b JOIN orders o ON b.id=o.buyer JOIN shipments s ON o.id=s.item WHERE s.id=13", &[]);
    });
}

#[test]
fn analyzed_join_uses_the_smaller_driver_and_preserves_outer_joins() {
    with_tables(|s| {
        let sql = "SELECT b.region FROM orders o JOIN buyers b ON o.id=b.id ORDER BY o.id";
        assert!(explain(s, sql).contains("TABLE SCAN on orders"));
        check(s, sql, &[8, 9, 7]);
        query(s, "ANALYZE orders").unwrap();
        assert!(explain(s, sql).contains("TABLE SCAN on orders"));
        check(s, sql, &[8, 9, 7]);
        query(s, "ANALYZE buyers").unwrap();
        let plan = explain(s, sql);
        assert!(
            plan.contains("TABLE SCAN on buyers") && plan.contains("PRIMARY KEY PROBE on orders"),
            "{plan}"
        );
        check(s, sql, &[8, 9, 7]);
        let outer = "SELECT o.id FROM orders o LEFT JOIN buyers b ON o.id=b.id WHERE b.id IS NULL ORDER BY o.id";
        assert!(explain(s, outer).contains("TABLE SCAN on orders"));
        check(s, outer, &[4, 5, 6]);
        let same =
            "SELECT a.id FROM orders a JOIN orders b ON a.buyer=b.buyer WHERE b.id=2 ORDER BY a.id";
        assert!(explain(s, same).contains("TABLE SCAN on orders"));
        check(s, same, &[1, 2, 3, 4]);
    });
}

#[test]
fn reordered_slots_retain_residuals_and_output_identity() {
    with_tables(|s| {
        query(s, "CREATE TABLE shipments(id INT PRIMARY KEY, item INT)").unwrap();
        query(s, "INSERT INTO shipments VALUES (11,5),(12,2)").unwrap();
        // Physical order is s,o,b, not its inverse b,s,o.
        let sql = "SELECT o.id,b.region,s.id FROM orders o JOIN buyers b ON o.buyer=b.id JOIN shipments s ON o.id=s.item AND 10+1=s.id WHERE b.region=9 ORDER BY o.region";
        let mut origins = Vec::new();
        s.query(sql.as_bytes(), None, false, |columns, _, _| {
            origins = columns
                .iter()
                .map(|c| (c.original_table.clone(), c.primary_key))
                .collect();
            Ok(())
        })
        .unwrap();
        assert_eq!(
            origins,
            [
                (b"orders".to_vec(), true),
                (b"buyers".to_vec(), false),
                (b"shipments".to_vec(), true)
            ]
        );
        let plan = explain(s, sql);
        assert!(plan.contains("PRIMARY KEY LOOKUP on shipments"), "{plan}");
        assert_eq!(
            query(s, sql).unwrap(),
            [vec![
                ScalarValue::integer(5),
                ScalarValue::integer(9),
                ScalarValue::integer(11)
            ]]
        );
        assert!(query(s, &sql.replace("b.region=9", "b.region=8"))
            .unwrap()
            .is_empty());
    });
}

#[test]
fn inner_on_filter_reaches_the_original_driver() {
    with_tables(|s| {
        for filter in ["AND b.id=1", "WHERE b.id=1"] {
            let sql = format!(
                "SELECT o.id FROM buyers b JOIN orders o ON b.id=o.buyer {filter} ORDER BY o.id"
            );
            let plan = explain(s, &sql);
            assert!(
                plan.contains("PRIMARY KEY LOOKUP on buyers") && plan.contains("INDEX PROBE"),
                "{plan}"
            );
            check(s, &sql, &[1, 2, 3, 4]);
        }
        check(s, "SELECT b.id FROM buyers b LEFT JOIN orders o ON b.id=o.buyer AND b.id=1 WHERE o.id IS NULL ORDER BY b.id", &[2, 3]);
    });
}

#[test]
fn included_columns_do_not_weaken_unique_lookups() {
    with_tables(|s| {
        for sql in [
            "CREATE TABLE items(id INT PRIMARY KEY, grp INT, code INT, extra INT)",
            "CREATE INDEX items_grp ON items(grp)",
            "CREATE UNIQUE INDEX items_cover ON items(code) INCLUDE(extra)",
            "INSERT INTO items VALUES(1,1,10,3),(2,1,11,4)",
        ] {
            query(s, sql).unwrap();
        }
        let sql = "SELECT id FROM items WHERE grp=1 AND code=11";
        let plan = explain(s, sql);
        assert!(plan.contains("items_cover"), "{plan}");
        check(s, sql, &[2]);
    });
}

#[test]
fn signed_lookup_covers_keys_in_primary_order() {
    with_tables(|s| {
        for sql in [
            "CREATE TABLE events(payload INT, grp INT, id INT PRIMARY KEY)",
            "CREATE INDEX events_grp ON events(grp)",
            "INSERT INTO events VALUES(8,7,2),(9,7,-3),(10,NULL,1),(11,7,0),(12,8,4)",
        ] {
            query(s, sql).unwrap();
        }
        let sql = "SELECT id AS k FROM events WHERE grp=7 ORDER BY k";
        let plan = explain(s, sql);
        assert!(
            plan.contains("INDEX ONLY LOOKUP") && !plan.contains("Sort"),
            "{plan}"
        );
        check(s, sql, &[-3, 0, 2]);
        check(
            s,
            "SELECT grp FROM events WHERE grp=7 AND id<2 ORDER BY id",
            &[7, 7],
        );
        check(
            s,
            "SELECT id FROM events WHERE grp=7 ORDER BY id DESC LIMIT 2",
            &[2, 0],
        );
        let other = "SELECT payload FROM events WHERE grp=7 ORDER BY id";
        assert!(explain(s, other).contains("SECONDARY INDEX LOOKUP"));
        check(s, other, &[9, 11, 8]);
        let residual = "SELECT id FROM events WHERE grp=7 AND payload=9";
        assert!(!explain(s, residual).contains("INDEX ONLY"));
        check(s, residual, &[-3]);
        query(s, "UPDATE events SET grp=7 WHERE id=1").unwrap();
        query(s, "DELETE FROM events WHERE id=0").unwrap();
        check(s, sql, &[-3, 1, 2]);
    });
}
