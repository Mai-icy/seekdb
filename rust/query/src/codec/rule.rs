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

//! Bound DML actions share the catalog expression codec with views.
//! Physical column IDs are replaced by stable attribute numbers on disk.
use super::*;
use ::sql_types::postgres::RuleEvent;

/// Fixed slots in a bound action. Only the target allows unqualified fields.
pub const TARGET: RelationIndex = RelationIndex(0);
pub const OLD: RelationIndex = RelationIndex(1);
pub const NEW: RelationIndex = RelationIndex(2);

#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
pub enum Overriding {
    User,
    System,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct ActionTarget {
    pub oid: Oid,
    pub only: bool,
    pub overriding: Option<Overriding>,
    pub returning: Vec<Expr>,
}

pub struct Definition<'sql> {
    pub condition: Option<Expr>,
    pub actions: Vec<BoundStatement<'sql, ActionTarget>>,
}

impl Definition<'_> {
    pub fn encode<C: Catalog>(
        mut self,
        owner: Oid,
        event: RuleEvent,
        catalog: &C,
    ) -> Result<(String, String, References), Error<C::Error>> {
        let refs = self.walk(owner, event, catalog, Direction::Store)?;
        let mut qual = Vec::new();
        if let Some(condition) = self.condition {
            format::write(&mut qual, &condition).map_err(Error::InvalidEncoding)?;
        } else {
            qual.extend_from_slice(b"<>");
        }
        let mut actions = Vec::new();
        format::write(&mut actions, &self.actions).map_err(Error::InvalidEncoding)?;
        let text = |bytes| String::from_utf8(bytes).map_err(|_| Error::InvalidDefinition);
        Ok((text(qual)?, text(actions)?, refs))
    }

}

impl Definition<'static> {
    pub fn decode<C: Catalog>(
        owner: Oid,
        event: RuleEvent,
        qual: &str,
        actions: &str,
        catalog: &C,
    ) -> Result<(Self, References), Error<C::Error>> {
        let condition = if qual == "<>" {
            None
        } else {
            Some(serde_json::from_str(qual).map_err(Error::InvalidEncoding)?)
        };
        let actions = serde_json::from_str(actions).map_err(Error::InvalidEncoding)?;
        let mut definition = Self { condition, actions };
        let refs = definition.walk(owner, event, catalog, Direction::Load)?;
        Ok((definition, refs))
    }

}

impl Definition<'_> {
    fn walk<C: Catalog>(
        &mut self,
        owner: Oid,
        event: RuleEvent,
        catalog: &C,
        direction: Direction,
    ) -> Result<References, Error<C::Error>> {
        let mut cx = Context::new(catalog, direction);
        cx.register(owner)?;
        cx.row_expression = true;
        cx.levels.push(Scope {
            // An empty slot cannot resolve any attribute. Validate scopes on
            // load too, before an action can be planned or deparsed.
            slots: vec![
                Slot::Output(0),
                if event == RuleEvent::Insert {
                    Slot::Output(0)
                } else {
                    Slot::Base(owner)
                },
                if event == RuleEvent::Delete {
                    Slot::Output(0)
                } else {
                    Slot::Base(owner)
                },
            ],
            targets: 0,
            subqueries: 0,
            cte_widths: Vec::new(),
        });
        if let Some(expr) = &mut self.condition {
            cx.expr(expr)?;
        }
        for action in &mut self.actions {
            cx.levels[0].targets = 0;
            cx.levels[0].slots[TARGET.0] = Slot::Output(0);
            if let BoundStatement::Notify(message) = action {
                if !message.valid() { return Err(Error::InvalidDefinition); }
                continue;
            }
            if let BoundStatement::Query(query) = action {
                cx.row_expression = false;
                cx.query(query)?;
                cx.row_expression = true;
                continue;
            }
            let target = action.target().ok_or(Error::InvalidDefinition)?.oid;
            let width = match &*action {
                BoundStatement::Insert { rows, .. } if rows.len() == 1 => rows[0].len(),
                BoundStatement::Update { assignments, .. } => 1 + assignments.len(),
                BoundStatement::Delete { .. } => 1,
                _ => 0,
            };
            if let Some(query) = action.source_mut().and_then(Option::as_mut) {
                if width == 0 || query.projection.len() != width {
                    return Err(Error::InvalidDefinition);
                }
                cx.row_expression = false;
                cx.query(query)?;
                cx.row_expression = true;
                cx.levels[0].targets = query.projection.len();
            }
            cx.register(target)?;
            if let BoundStatement::Insert { conflict_key: Some(key), .. } = action {
                let number = match direction {
                    Direction::Store => *cx.attribute_numbers.get(&(target, key.0)).ok_or(Error::InvalidDefinition)?,
                    Direction::Load => i16::try_from(key.0).map_err(|_| Error::InvalidDefinition)?,
                };
                let (id, _) = cx.relations[&target].attributes.get(&number).ok_or(Error::InvalidDefinition)?;
                if number <= 0 { return Err(Error::InvalidDefinition) }
                cx.references.relations.entry(target).or_default().insert(number);
                *key = if direction == Direction::Store { CatalogColumnId(number as u64) } else { *id };
            }
            cx.levels[0].slots[TARGET.0] = match action {
                BoundStatement::Insert { .. } => Slot::Output(0),
                _ => Slot::Base(target),
            };
            // RETURNING sees the final target row even for an INSERT.
            if let Some(options) = action.target_mut() {
                let saved = std::mem::replace(&mut cx.levels[0].slots[0], Slot::Base(target));
                for expr in &mut options.returning {
                    cx.expr(expr)?;
                }
                cx.levels[0].slots[0] = saved;
            }
            let rows = match action {
                BoundStatement::Query(_) | BoundStatement::Notify(_) => return Err(Error::InvalidDefinition),
                BoundStatement::Insert { rows, .. } => {
                    let Some(first) = rows.first() else {
                        return Err(Error::InvalidDefinition);
                    };
                    if rows.len() > 1
                        && (first.is_empty()
                            || rows[1..]
                                .iter()
                                .any(|row| !row.iter().map(|a| a.column).eq(first.iter().map(|a| a.column))))
                    {
                        return Err(Error::InvalidDefinition);
                    }
                    rows.as_mut_slice()
                }
                BoundStatement::Update { filter, assignments, .. } => {
                    for predicate in filter {
                        cx.predicate(predicate)?;
                    }
                    if assignments.is_empty() {
                        return Err(Error::InvalidDefinition);
                    }
                    std::slice::from_mut(assignments)
                }
                BoundStatement::Delete { filter, .. } => {
                    for predicate in filter {
                        cx.predicate(predicate)?;
                    }
                    continue;
                }
            };
            for assignments in rows {
                let mut seen = BTreeSet::new();
                for item in assignments {
                    let number = match direction {
                        Direction::Store => *cx
                            .attribute_numbers
                            .get(&(target, item.column.0))
                            .ok_or(Error::InvalidDefinition)?,
                        Direction::Load => i16::try_from(item.column.0).map_err(|_| Error::InvalidDefinition)?,
                    };
                    let (id, ty) = cx.relations[&target]
                        .attributes
                        .get(&number)
                        .ok_or(Error::InvalidDefinition)?;
                    if number <= 0 || *ty != item.target_type || !seen.insert(number) {
                        return Err(Error::InvalidDefinition);
                    }
                    cx.references.relations.entry(target).or_default().insert(number);
                    item.column = match direction {
                        Direction::Store => CatalogColumnId(number as u64),
                        Direction::Load => *id,
                    };
                    if matches!(&item.value, AssignmentValue::ArrayElements(edits) if edits.is_empty()) {
                        return Err(Error::InvalidDefinition);
                    }
                    for expr in item.value.expressions_mut() {
                        cx.expr(expr)?;
                    }
                }
            }
        }
        if cx.references.relations.get(&owner).is_some_and(BTreeSet::is_empty) {
            cx.references.relations.remove(&owner);
        }
        Ok(cx.references)
    }
}

/// Visit expressions with their distance from the rule scope. A subquery can
/// have ordinary correlations as well as references to the event images.
pub fn source_expressions(query: &mut Query<'_>, depth: usize, visit: &mut impl FnMut(&mut Expr, usize)) {
    for target in &mut query.projection {
        visit(&mut target.expression, depth);
    }
    for test in query.filter.iter_mut().chain(&mut query.having) {
        test.for_each_child_mut(|e| visit(e, depth));
    }
    for (_, node) in &mut query.sources.nodes {
        if let Source::Join { conditions, .. } = node {
            for test in conditions {
                test.for_each_child_mut(|e| visit(e, depth));
            }
        }
    }
    for key in query.order.iter_mut().chain(query.grouping.iter_mut().flat_map(|g| &mut g.keys)) {
        visit(&mut key.expression, depth);
    }
    if let Some(limit) = &mut query.limit {
        for value in limit.count.iter_mut().chain(&mut limit.offset) {
            visit(&mut value.expression, depth);
        }
    }
    for entry in &mut query.relations {
        match entry {
            RangeTableEntry::Derived { query, .. } => source_expressions(query, depth + 1, visit),
            RangeTableEntry::Values { cells, .. } => cells.iter_mut().for_each(|e| visit(e, depth)),
            _ => {}
        }
    }
    for child in query.subqueries.iter_mut().chain(query.common_tables.iter_mut().map(|cte| &mut cte.query)) {
        source_expressions(child, depth + 1, visit);
    }
    if let Some(set) = &mut query.set {
        match &mut set.input {
            SetInput::Compound(branches) => {
                for branch in branches {
                    source_expressions(&mut branch.query, depth + 1, visit);
                }
            }
            SetInput::Values { rows, .. } => rows.iter_mut().for_each(|e| visit(e, depth)),
            SetInput::Recursive(_) => {}
        }
    }
}
