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

//! Reorder only independently bound, connected integer equijoins.
//! Search borrows metadata. The winning order consumes each binding once.

use crate::join::{self, Edge, Input, JoinStats};
use crate::pipeline::Pipeline;
use crate::LogicalPlan;
use query::{ColumnRef, Comparison, ComparisonType, Expr, JoinKind, Predicate, RelationIndex};

/// Both directions are needed because early filters use physical order,
/// while the final projection and column origins retain SQL identities.
pub struct Layout {
    order: Vec<usize>,
    positions: Vec<usize>,
}

impl Layout {
    pub fn restore(self, remaining: &mut [Predicate]) -> Vec<usize> {
        for p in remaining {
            remap(p, &self.order);
        }
        self.positions
    }
}

pub(super) fn apply<E>(
    pipeline: &Pipeline,
    mut node: &mut LogicalPlan<'_>,
    filters: &mut Vec<Predicate>,
    lookup: impl Fn(&query::RelationRef<'_>) -> Result<Option<JoinStats>, E>,
) -> Result<Option<Layout>, E> {
    let mut scans = Vec::new();
    let mut clauses = Vec::new();
    while let LogicalPlan::Join {
        left,
        right,
        kind: JoinKind::Inner,
        conditions,
    } = node
    {
        if scans.len() + 1 == join::MAX {
            return Ok(None);
        }
        scans.push(&mut **right);
        clauses.push(conditions);
        node = left;
    }
    if scans.is_empty() {
        return Ok(None);
    }
    scans.push(node);
    scans.reverse();
    clauses.reverse();

    for clause in &mut clauses {
        pipeline.run(clause);
    }
    let mut stats = Vec::with_capacity(scans.len());
    for (id, scan) in scans.iter().enumerate() {
        let LogicalPlan::Scan { relation, table } = &**scan else {
            return Ok(None);
        };
        if relation.0 != id || table.index_hints.is_some() {
            return Ok(None);
        }
        // StorageCatalog consumes equal table IDs in binding order.
        if scans[..id].iter().any(|prior|
            matches!(&**prior, LogicalPlan::Scan { table: other, .. } if other.id == table.id))
        {
            return Ok(None);
        }
        let Some(info) = lookup(table)? else {
            return Ok(None);
        };
        stats.push(info);
    }
    let mut inputs: Vec<_> = stats
        .iter()
        .map(|s| Input {
            rows: s.rows,
            point: false,
        })
        .collect();
    let mut edges = Vec::new();
    for p in clauses.iter().flat_map(|c| c.iter()).chain(filters.iter()) {
        let Predicate::Compare {
            left,
            right,
            operator,
            comparison_type: ComparisonType::Value,
        } = p
        else {
            return Ok(None);
        };
        let Expr::Column(ColumnRef::Column(a)) = left else {
            return Ok(None);
        };
        let Some(aid) = a.catalog_id() else {
            return Ok(None);
        };
        let i = a.relation.0;
        if i >= stats.len() || !a.column_type.sql_type.is_signed_integer() {
            return Ok(None);
        }
        let a_primary = stats[i].primary == aid.0;
        match right {
            Expr::SignedInteger { .. } => {
                inputs[i].point |= a_primary && *operator == Comparison::Eq;
            }
            Expr::Column(ColumnRef::Column(b))
                if *operator == Comparison::Eq
                    && a.column_type.sql_type == b.column_type.sql_type =>
            {
                let Some(bid) = b.catalog_id() else {
                    return Ok(None);
                };
                let j = b.relation.0;
                if j == i || j >= stats.len() {
                    return Ok(None);
                }
                edges.push(Edge {
                    left: i,
                    right: j,
                    left_primary: a_primary,
                    right_primary: stats[j].primary == bid.0,
                    left_indexed: stats[i].indexes.contains(&aid.0),
                    right_indexed: stats[j].indexes.contains(&bid.0),
                });
            }
            _ => return Ok(None),
        }
    }
    // These comparisons are safe after validating the whole inner join.
    // A driving point read is useful even when SQL order already wins.
    for clause in &mut clauses {
        filters.extend(clause.extract_if(.., |p| {
            matches!(
                p,
                Predicate::Compare {
                    right: Expr::SignedInteger { .. },
                    ..
                }
            )
        }));
    }
    let Some(order) = join::order(&inputs, &edges) else {
        return Ok(None);
    };
    let mut positions = vec![0; order.len()];
    let mut tables: Vec<_> = scans
        .iter_mut()
        .map(|scan| std::mem::replace(*scan, LogicalPlan::OneRow))
        .collect();
    for (pos, &id) in order.iter().enumerate() {
        positions[id] = pos;
        std::mem::swap(scans[pos], &mut tables[id]);
        if let LogicalPlan::Scan { relation, .. } = &mut *scans[pos] {
            *relation = RelationIndex(pos);
        }
    }
    // An inner ON comparison can run as soon as both operands exist.
    for p in &mut *filters {
        remap(p, &positions);
    }
    let start = filters.len();
    for clause in &mut clauses {
        filters.append(clause);
    }
    for mut p in filters.drain(start..) {
        let last = remap(&mut p, &positions);
        clauses[last - 1].push(p);
    }
    Ok(Some(Layout { order, positions }))
}

/// All operands have been checked above. A WHERE predicate may survive
/// join lowering and then needs its original logical identity again.
fn remap(predicate: &mut Predicate, mapping: &[usize]) -> usize {
    let mut last = 0;
    if let Predicate::Compare { left, right, .. } = predicate {
        for expr in [left, right] {
            if let Expr::Column(ColumnRef::Column(var)) = expr {
                var.relation.0 = mapping[var.relation.0];
                last = last.max(var.relation.0);
            }
        }
    }
    last
}
