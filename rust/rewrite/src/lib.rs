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

//! Rewrite bound statements before planning. No optimizer or executor dependencies.

mod statement;
pub use statement::{DmlRule, Statement, Target};

use query::{Expr, LogicalOperator, Predicate, Query, RangeTableEntry, SetInput, Source};

mod generated;
pub use generated::{expand_virtuals, expand_write};

pub fn query(block: &mut Query<'_>) {
    for child in &mut block.subqueries {
        query(child);
    }
    for definition in &mut block.common_tables {
        query(&mut definition.query);
    }
    for relation in &mut block.relations {
        match relation {
            RangeTableEntry::Table(table) => {
                if let Some(snapshot) = &mut table.snapshot {
                    expression(snapshot);
                }
            }
            RangeTableEntry::Derived {
                query: child,
                snapshot,
                ..
            } => {
                query(child);
                if let Some(snapshot) = snapshot {
                    expression(snapshot);
                }
            }
            RangeTableEntry::View {
                table,
                query: child,
            } => {
                query(child);
                if let Some(snapshot) = &mut table.snapshot {
                    expression(snapshot);
                }
            }
            RangeTableEntry::Values { cells, .. } => cells.iter_mut().for_each(expression),
            RangeTableEntry::Generator { argument, .. } => expression(argument),
            RangeTableEntry::JsonTable(table) => expression(&mut table.document),
            RangeTableEntry::CommonTable { .. } | RangeTableEntry::WorkingTable { .. } => {}
        }
    }
    if let Some(set) = &mut block.set {
        match &mut set.input {
            SetInput::Compound(branches) => {
                for branch in branches {
                    query(&mut branch.query);
                }
            }
            SetInput::Values { rows, .. } => rows.iter_mut().for_each(expression),
            SetInput::Recursive(branches) => branches.iter_mut().for_each(query),
        }
    }
    for key in block
        .order
        .iter_mut()
        .chain(block.grouping.iter_mut().flat_map(|g| &mut g.keys))
    {
        expression(&mut key.expression);
    }
    if let Some(limit) = &mut block.limit {
        if let Some(count) = &mut limit.count {
            expression(&mut count.expression);
        }
        if let Some(offset) = &mut limit.offset {
            expression(&mut offset.expression);
        }
    }
    conditions(&mut block.filter);
    conditions(&mut block.having);
    for (_, source) in &mut block.sources.nodes {
        if let Source::Join { conditions: on, .. } = source {
            conditions(on);
        }
    }
    for column in &mut block.projection {
        expression(&mut column.expression);
    }
}

fn conditions(values: &mut Vec<Predicate>) {
    let mut rewritten = Vec::with_capacity(values.len());
    for mut value in std::mem::take(values) {
        predicate(&mut value);
        match value {
            Predicate::Logical {
                operator: LogicalOperator::And,
                operands,
            } => {
                rewritten.extend(operands.into_iter().map(|operand| match operand {
                    Expr::Predicate(test) => *test,
                    other => Predicate::Truth(other),
                }));
            }
            other => rewritten.push(other),
        }
    }
    *values = rewritten;
}

fn expression(expr: &mut Expr) {
    if let Expr::Predicate(test) = expr {
        predicate(test);
    } else {
        expr.for_each_child_mut(expression);
    }
}

fn predicate(value: &mut Predicate) {
    value.for_each_child_mut(expression);
    if !matches!(
        value,
        Predicate::Membership { .. } | Predicate::Between { .. }
    ) {
        return;
    }
    *value = match std::mem::replace(value, Predicate::Truth(Expr::Null)) {
        Predicate::Membership {
            subject,
            values,
            comparison_type,
            operator,
            negated,
        } => Predicate::membership(subject, values, comparison_type, operator, negated),
        Predicate::Between {
            subject,
            lower,
            upper,
            comparison_types,
            operators,
            negated,
        } => Predicate::between(subject, lower, upper, comparison_types, operators, negated),
        _ => unreachable!(),
    };
}

pub enum Failure {
    Recursion,
    Limit,
}

/// Shared rewrite policy. Each invocation owns its expansion budget.
pub struct Rewriter<E> {
    fail: fn(Failure) -> E,
}

impl<E> Rewriter<E> {
    pub const fn new(fail: fn(Failure) -> E) -> Self {
        Self { fail }
    }

    fn visit<K: PartialEq>(&self, path: &[K], key: &K, visited: &mut usize) -> Result<(), E> {
        if path.contains(key) {
            return Err((self.fail)(Failure::Recursion));
        }
        *visited += 1;
        if path.len() >= 32 || *visited > 4096 {
            return Err((self.fail)(Failure::Limit));
        }
        Ok(())
    }

    /// Resolve each view in the context of its immediate parent. A sibling
    /// reference to the same view is independent of the active path.
    pub fn expand_views(
        &self,
        block: &mut Query<'_>,
        views: Option<&std::collections::BTreeSet<query::codec::Oid>>,
        mut resolve: impl FnMut(
            &query::RelationRef<'_>,
            Option<query::codec::Oid>,
        ) -> Result<Option<Box<Query<'static>>>, E>,
    ) -> Result<(), E> {
        let mut visited = 0;
        expand_block(block, &mut |reference, path| {
            if path.is_empty() && views.is_some_and(|ids| !ids.contains(&reference.id)) {
                return Ok(None);
            }
            self.visit(path, &reference.id, &mut visited)?;
            resolve(reference, path.last().copied())
        }, &mut Vec::new())
    }
}

fn expand_block<E>(
    block: &mut Query<'_>,
    resolve: &mut impl FnMut(
        &query::RelationRef<'_>,
        &[query::codec::Oid],
    ) -> Result<Option<Box<Query<'static>>>, E>,
    path: &mut Vec<query::codec::Oid>,
) -> Result<(), E> {
    use query::{RangeTableEntry as Entry, SetInput};
    for mut entry in std::mem::take(&mut block.relations) {
        match &mut entry {
            Entry::Table(table) => {
                if let Some(mut child) = resolve(table, path)? {
                    path.push(table.id);
                    expand_block(&mut child, resolve, path)?;
                    path.pop();
                    let Entry::Table(table) = entry else {
                        unreachable!()
                    };
                    entry = Entry::View {
                        table,
                        query: child,
                    };
                }
            }
            Entry::Derived { query, .. } => expand_block(query, resolve, path)?,
            _ => {}
        }
        block.relations.push(entry);
    }
    for child in &mut block.subqueries {
        expand_block(child, resolve, path)?;
    }
    for cte in &mut block.common_tables {
        expand_block(&mut cte.query, resolve, path)?;
    }
    if let Some(set) = &mut block.set {
        match &mut set.input {
            SetInput::Compound(branches) => {
                for branch in branches {
                    expand_block(&mut branch.query, resolve, path)?;
                }
            }
            SetInput::Recursive(branches) => {
                for branch in branches.iter_mut() {
                    expand_block(branch, resolve, path)?;
                }
            }
            SetInput::Values { .. } => {}
        }
    }
    Ok(())
}
