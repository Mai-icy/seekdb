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

//! Integer constraints shared by statement pruning and predicate placement.

use super::predicate::{column, comparison, join_key};
use query::{Comparison, ComparisonType, Expr, Predicate};
use sql_types::Oid;

type Key = (usize, u64);

struct Class<'a> {
    members: Vec<(Key, &'a Expr)>,
    lower: i128,
    upper: i128,
    excluded: Vec<i64>,
}

impl<'a> Class<'a> {
    fn index(classes: &mut Vec<Self>, expr: &'a Expr) -> Option<usize> {
        let key = column(expr)?;
        if let Some(i) = classes
            .iter()
            .position(|c| c.members.iter().any(|m| m.0 == key))
        {
            return Some(i);
        }
        // Other types also use signed storage, e.g. dates and OIDs.
        let bits = match expr.sql_type()?.builtin()? {
            Oid::INT2 => 16,
            Oid::INT4 => 32,
            Oid::INT8 => 64,
            _ => return None,
        };
        let magnitude = 1_i128 << (bits - 1);
        classes.push(Self {
            members: vec![(key, expr)],
            lower: -magnitude,
            upper: magnitude - 1,
            excluded: Vec::new(),
        });
        Some(classes.len() - 1)
    }

    fn empty(&self) -> bool {
        self.lower > self.upper
            || (self.lower == self.upper && self.excluded.contains(&(self.lower as i64)))
    }
}

// Merge all equality edges before considering bounds. A bridge between two
// existing classes must propagate constraints in both directions.
fn classes<'a>(tests: impl Iterator<Item = &'a Predicate>) -> Option<Vec<Class<'a>>> {
    use Comparison::*;
    let mut groups = Vec::new();
    let mut facts = Vec::new();
    for (i, test) in tests.enumerate() {
        if i >= 64 {
            return None;
        }
        let Predicate::Compare {
            left,
            right,
            comparison_type: ComparisonType::Value,
            ..
        } = test
        else {
            return None;
        };
        if let Some(cmp) = comparison(test) {
            facts.push((left, cmp));
        } else if join_key(test) && left.sql_type() == right.sql_type() {
            let a = Class::index(&mut groups, left)?;
            let b = Class::index(&mut groups, right)?;
            if a != b {
                let other = groups.swap_remove(a.max(b));
                groups[a.min(b)].members.extend(other.members);
            }
        } else {
            return None;
        }
    }
    for (expr, cmp) in facts {
        let i = Class::index(&mut groups, expr)?;
        let group = &mut groups[i];
        // Widen before converting strict limits to inclusive integer bounds.
        let v = i128::from(cmp.value);
        match cmp.op {
            Eq => {
                group.lower = group.lower.max(v);
                group.upper = group.upper.min(v);
            }
            Gt | Ge => group.lower = group.lower.max(v + i128::from(cmp.op == Gt)),
            Lt | Le => group.upper = group.upper.min(v - i128::from(cmp.op == Lt)),
            Ne => group.excluded.push(cmp.value),
            NullSafeEq => return None,
        }
    }
    Some(groups)
}

pub(crate) fn incompatible<'a>(tests: impl Iterator<Item = &'a Predicate>) -> bool {
    classes(tests).is_some_and(|groups| groups.iter().any(Class::empty))
}
