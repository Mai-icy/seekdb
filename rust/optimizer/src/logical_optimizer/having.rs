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

//! Filter complete groups before aggregation. A global aggregate and an
//! empty grouping set can emit a row even when there are no input tuples.

use super::{predicate::column, PlanRule};
use crate::{logical_plan::join::plain_scan, LogicalPlan, Unsupported};
use query::{Expr, Predicate};
use sql_types::postgres::builtins::procedure::*;

pub struct PushDownHaving;

// Avoid suppressing evaluation of arbitrary aggregate arguments or calls.
pub(super) fn safe(expr: &Expr) -> bool {
    match expr {
        Expr::Column(_) | Expr::SignedInteger { .. } => true,
        Expr::Aggregate(a) => {
            a.ordered_alias.is_none()
                && a.filter.is_none()
                && a.order.is_empty()
                && a.function.is_some_and(|f| {
                    matches!(
                        f.oid,
                        COUNT_STAR
                            | COUNT_ANY
                            | MIN_INT2
                            | MIN_INT4
                            | MIN_INT8
                            | MAX_INT2
                            | MAX_INT4
                            | MAX_INT8
                            | SUM_INT2
                            | SUM_INT4
                            | SUM_INT8
                    )
                })
                && a.arguments
                    .iter()
                    .all(|arg| matches!(arg, Expr::Column(_) | Expr::SignedInteger { .. }))
        }
        _ => false,
    }
}

fn simple(p: &Predicate) -> bool {
    match p {
        Predicate::Compare {
            left,
            right,
            operator,
            ..
        } => crate::access::key_comparison(*operator).is_some() && safe(left) && safe(right),
        Predicate::NullTest {
            operand,
            row_width: None,
            ..
        } => safe(operand),
        _ => false,
    }
}

impl PlanRule for PushDownHaving {
    fn rewrite(&self, node: &mut LogicalPlan<'_>) -> Result<(), Unsupported> {
        let LogicalPlan::Aggregate {
            semantics,
            input,
            sets,
            having,
            keys,
            columns,
        } = node
        else {
            return Ok(());
        };
        if having.is_empty()
            || !semantics.safe_hidden_targets
            || keys.is_empty()
            || !sets.is_empty()
            || !having.iter().all(simple)
            || !columns.iter().all(|p| safe(&p.expression))
        {
            return Ok(());
        }
        let scan = match input.as_ref() {
            LogicalPlan::Filter { input, predicates } if predicates.iter().all(simple) => {
                input.as_ref()
            }
            n => n,
        };
        // Filtering above an ordinary join still sees the original rows.
        // The following rules decide which inputs may consume the filter.
        if !plain_scan(scan, 0)
            && !matches!(scan, LogicalPlan::Join { lock: None, on_probes, .. }
            if on_probes.is_empty() && matches!(semantics.joins, crate::JoinScope::Explicit(_)))
        {
            return Ok(());
        }
        let Some(group) = keys
            .iter()
            .map(|k| {
                column(match &k.expression {
                    Expr::OutputRef { index, .. } => &columns.get(index.0)?.expression,
                    expr => expr,
                })
            })
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(());
        };
        // Every operand must be fixed within the group. In particular,
        // retain aggregate tests and predicates on non-key columns.
        let movable = |expr: &Expr| {
            matches!(expr, Expr::SignedInteger { .. })
                || column(expr).is_some_and(|id| group.contains(&id))
        };
        let moved: Vec<_> = having
            .extract_if(.., |p| !p.any_child(|e| !movable(e)))
            .collect();
        if !moved.is_empty() {
            if let LogicalPlan::Filter { predicates, .. } = input.as_mut() {
                predicates.extend(moved);
            } else {
                **input = LogicalPlan::Filter {
                    input: Box::new(std::mem::replace(&mut **input, LogicalPlan::OneRow)),
                    predicates: moved,
                };
            }
        }
        Ok(())
    }
}
