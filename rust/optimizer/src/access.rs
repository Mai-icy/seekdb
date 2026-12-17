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

//! Derive inclusive storage bounds without discarding residual filters.

use query::{ColumnRef, Comparison, Expr, Predicate};

/// Deterministic fallback when cardinality estimates are unavailable.
/// A primary point read bypasses candidate enumeration entirely.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Rank {
    UniqueEquality,
    BoundedPrimary,
    Equality,
    OpenPrimary,
    IndexRange,
    FullScan,
}

pub struct IndexColumn {
    pub id: u64,
    pub unique: bool,
    pub signed: bool,
    pub use_range: bool,
}

impl IndexColumn {
    pub fn equality_rank(&self) -> Rank {
        if self.unique {
            Rank::UniqueEquality
        } else {
            Rank::Equality
        }
    }
}

pub fn signed_range(filter: &[Predicate], column_id: u64) -> Option<(i64, i64)> {
    let column = |expr: &Expr| {
        matches!(expr, Expr::Column(ColumnRef::Column(var))
        if var.catalog_id() == Some(query::CatalogColumnId(column_id))
            && var.column_type.sql_type.is_signed_integer())
    };
    let mut lower = i64::MIN;
    let mut upper = i64::MAX;
    let mut found = false;
    for predicate in filter {
        if let Predicate::Between {
            subject,
            lower: Expr::SignedInteger { value: lo, .. },
            upper: Expr::SignedInteger { value: hi, .. },
            operators: [Comparison::Ge, Comparison::Le],
            negated: false,
            ..
        } = predicate
        {
            if column(subject) {
                lower = lower.max(*lo);
                upper = upper.min(*hi);
                found = true;
            }
            continue;
        }
        let Predicate::Compare {
            operator,
            left,
            right,
            comparison_type: query::ComparisonType::Value,
        } = predicate
        else {
            continue;
        };
        let (literal, reversed) = if column(left) {
            (right, false)
        } else if column(right) {
            (left, true)
        } else {
            continue;
        };
        let Expr::SignedInteger { value, .. } = *literal else {
            continue;
        };
        match (operator, reversed) {
            (Comparison::Gt, false) | (Comparison::Lt, true) => {
                lower = lower.max(value.saturating_add(1))
            }
            (Comparison::Ge, false) | (Comparison::Le, true) => lower = lower.max(value),
            (Comparison::Lt, false) | (Comparison::Gt, true) => {
                upper = upper.min(value.saturating_sub(1))
            }
            (Comparison::Le, false) | (Comparison::Ge, true) => upper = upper.min(value),
            _ => continue,
        }
        found = true;
    }
    // The executor rechecks the predicates, including strict bounds at
    // either end of the signed key space.
    found.then_some((lower, upper))
}
