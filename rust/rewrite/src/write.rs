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

//! Expand unconditional write rules before planning. The caller owns catalog
//! lookups, permissions and locks. Each product is still a bound statement.

use super::Rewriter;
use query::{codec::Oid, Assignment, AssignmentValue, BoundWrite, CatalogColumnId};

pub struct Rule<A> {
    pub instead: bool,
    /// DO NOTHING has no product, but can still suppress the original.
    pub action: Option<A>,
}

pub struct Statement<T, A> {
    pub relation: Oid,
    pub target: T,
    pub write: BoundWrite,
    /// Matching rules in rule-name order.
    pub rules: Vec<Rule<A>>,
}

pub struct Product<T> {
    pub target: T,
    pub write: BoundWrite,
    pub can_set_tag: bool,
}

impl<E> Rewriter<E> {
    pub fn write<T, A>(
        &self,
        statement: Statement<T, A>,
        mut fire: impl FnMut(&BoundWrite, A) -> Result<Statement<T, A>, E>,
    ) -> Result<Vec<Product<T>>, E> {
        let mut products = Vec::with_capacity(1);
        let event = std::mem::discriminant(&statement.write);
        let mut expansion = Expansion { path: Vec::new(), visited: 0, rewriter: self, fire: &mut fire };
        expansion.expand(statement, true, &mut products)?;
        // The original owns the command count. If suppressed, only the last
        // INSTEAD product of the same command type can take its place.
        let mut found = false;
        for product in products.iter_mut().rev() {
            product.can_set_tag &= !found && std::mem::discriminant(&product.write) == event;
            found |= product.can_set_tag;
        }
        Ok(products)
    }
}

struct Expansion<'a, E, F> {
    path: Vec<(Oid, std::mem::Discriminant<BoundWrite>)>,
    visited: usize,
    rewriter: &'a Rewriter<E>,
    fire: &'a mut F,
}

impl<E, F> Expansion<'_, E, F> {
    fn expand<T, A>(
        &mut self,
        statement: Statement<T, A>,
        can_set_tag: bool,
        products: &mut Vec<Product<T>>,
    ) -> Result<(), E>
    where
        F: FnMut(&BoundWrite, A) -> Result<Statement<T, A>, E>,
    {
        let Statement { relation, target, write, rules } = statement;
        let event = (relation, std::mem::discriminant(&write));
        self.rewriter.visit(&self.path, &event, &mut self.visited)?;
        let start = products.len();
        let mut keep = true;
        if !rules.is_empty() {
            self.path.push(event);
            for rule in rules {
                keep &= !rule.instead;
                if let Some(action) = rule.action {
                    let next = (self.fire)(&write, action)?;
                    self.expand(next, can_set_tag && rule.instead, products)?;
                }
            }
            self.path.pop();
        }
        if keep {
            // INSERT products run after the original. UPDATE and DELETE
            // products must see the old rows and run before it.
            let position = if matches!(write, BoundWrite::Insert(_)) { start } else { products.len() };
            products.insert(position, Product { target, write, can_set_tag });
        }
        Ok(())
    }
}

/// Substitute NEW references with bound expressions, preserving parameter
/// slots. The template supplies the source default (or NULL), never the
/// receiving table's default for a referenced but omitted source column.
pub fn project_insert(
    rows: &[Vec<Assignment>],
    columns: &[(CatalogColumnId, Assignment)],
) -> BoundWrite {
    BoundWrite::Insert(rows.iter().map(|row| {
        columns.iter().map(|(source, dest)| {
            let value = row.iter()
                .find(|a| a.column == *source)
                .map(|a| &a.value)
                .filter(|v| !matches!(v, AssignmentValue::Default))
                .unwrap_or(&dest.value);
            Assignment { column: dest.column, target_type: dest.target_type.clone(), value: value.clone() }
        }).collect()
    }).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Failure;

    const REWRITER: Rewriter<Failure> = Rewriter::new(|e| e);

    fn insert(id: u32, rules: Vec<Rule<u32>>) -> Statement<u32, u32> {
        Statement { relation: Oid(id), target: id, write: BoundWrite::Insert(vec![]), rules }
    }

    #[test]
    fn only_active_ancestors_are_recursive() {
        let also = || Rule { instead: false, action: Some(2) };
        let root = insert(1, vec![also(), also()]);
        let products = REWRITER.write(root, |_, id| Ok(insert(id, vec![]))).ok().unwrap();
        let commands: Vec<_> = products.iter().map(|p| (p.target, p.can_set_tag)).collect();
        assert_eq!(commands, [(1, true), (2, false), (2, false)]);
        let recursive = REWRITER.write(insert(1, vec![also()]), |_, id| Ok(insert(id, vec![also()])));
        assert!(matches!(recursive, Err(Failure::Recursion)));
    }

    #[test]
    fn only_the_last_replacement_reports_its_count() {
        let instead = |action| Rule { instead: true, action };
        let root = insert(1, vec![instead(Some(2)), instead(Some(3)), instead(None)]);
        let products = REWRITER.write(root, |_, id| Ok(insert(id, vec![]))).ok().unwrap();
        let commands: Vec<_> = products.iter().map(|p| (p.target, p.can_set_tag)).collect();
        assert_eq!(commands, [(2, false), (3, true)]);
        let suppressed = insert(1, vec![instead(None)]);
        assert!(REWRITER.write(suppressed, |_, _| unreachable!()).ok().unwrap().is_empty());
    }

    #[test]
    fn long_acyclic_chains_stop_at_the_budget() {
        let next = |id| Rule { instead: true, action: Some(id + 1) };
        let result = REWRITER.write(insert(1, vec![next(1)]), |_, id| Ok(insert(id, vec![next(id)])));
        assert!(matches!(result, Err(Failure::Limit)));
    }

    #[test]
    fn update_products_precede_the_original_and_do_not_take_its_tag() {
        let mut root = insert(1, vec![Rule { instead: false, action: Some(2) }]);
        root.write = BoundWrite::Update { filter: vec![], assignments: vec![] };
        let result = REWRITER.write(root, |_, id| Ok(insert(id, vec![]))).ok().unwrap();
        assert_eq!(result[0].target, 2);
        assert!(!result[0].can_set_tag);
        assert_eq!(result[1].target, 1);
        assert!(result[1].can_set_tag);
    }
}
