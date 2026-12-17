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

use super::{LogicalPlan, PlanCatalog};
use optimizer::join::{self, Edge, Input};
use query::{ColumnRef, Comparison, ComparisonType, Expr, JoinKind, Predicate, RelationIndex};

/// Maps physical slots to logical relation numbers. An empty map is identity.
pub(super) fn apply<C: PlanCatalog>(
    mut node: &mut LogicalPlan<'_>,
    filters: &mut Vec<Predicate>,
    catalog: &C,
) -> Result<Vec<usize>, C::Error> {
    let mut scans = Vec::new();
    let mut clauses = Vec::new();
    while let LogicalPlan::Join {
        left,
        right,
        kind: JoinKind::Inner,
        conditions,
    } = node
    {
        if scans.len() == 5 {
            return Ok(Vec::new());
        }
        scans.push(&mut **right);
        clauses.push(conditions);
        node = left;
    }
    if scans.is_empty() {
        return Ok(Vec::new());
    }
    scans.push(node);
    scans.reverse();
    clauses.reverse();

    let mut stats = Vec::new();
    let mut seen = Vec::new();
    for (id, scan) in scans.iter().enumerate() {
        let LogicalPlan::Scan { relation, table } = &**scan else {
            return Ok(Vec::new());
        };
        if relation.0 != id || table.index_hints.is_some() {
            return Ok(Vec::new());
        }
        // StorageCatalog consumes equal table IDs in binding order.
        if seen.contains(&table.id) {
            return Ok(Vec::new());
        }
        seen.push(table.id);
        let Some(info) = catalog.join_stats(table)? else {
            return Ok(Vec::new());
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
            return Ok(Vec::new());
        };
        let Expr::Column(ColumnRef::Column(a)) = left else {
            return Ok(Vec::new());
        };
        let Some(aid) = a.catalog_id() else {
            return Ok(Vec::new());
        };
        let i = a.relation.0;
        if i >= stats.len() || !a.column_type.sql_type.is_signed_integer() {
            return Ok(Vec::new());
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
                    return Ok(Vec::new());
                };
                let j = b.relation.0;
                if j == i || j >= stats.len() {
                    return Ok(Vec::new());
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
            _ => return Ok(Vec::new()),
        }
    }
    let Some(order) = join::order(&inputs, &edges) else {
        return Ok(Vec::new());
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
    // Treat one-table ON filters like WHERE to enable a driving point read.
    for p in &mut *filters {
        remap(p, &positions);
    }
    let predicates: Vec<_> = clauses.iter_mut().flat_map(|c| c.drain(..)).collect();
    for mut p in predicates {
        let last = remap(&mut p, &positions);
        if matches!(
            p,
            Predicate::Compare {
                right: Expr::SignedInteger { .. },
                ..
            }
        ) {
            filters.push(p);
        } else {
            clauses[last - 1].push(p);
        }
    }
    Ok(order)
}

/// All operands have been checked above. A WHERE predicate may survive
/// join lowering and then needs its original logical identity again.
pub(super) fn remap(predicate: &mut Predicate, mapping: &[usize]) -> usize {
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
