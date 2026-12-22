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

//! Rewrite bound statements before planning. Catalog reads, authorization and
//! row capture stay with the caller. No execution handles enter stored rules.

use super::Rewriter;
use query::{codec::Oid, BoundStatement, Expr, Query, WriteKind};

pub struct DmlRule<A> {
    pub instead: bool,
    pub condition: Option<Expr>,
    /// DO NOTHING has no product, but can still suppress the original.
    pub actions: Vec<A>,
}

/// A write target owns its pending rules on entry. On exit it carries the
/// exclusions and command-tag policy needed to execute this particular write.
pub struct Target<T, A> {
    pub relation: Oid,
    pub data: T,
    pub rules: Vec<DmlRule<A>>,
    pub can_set_tag: bool,
    /// Keep the original only where none of these tests is TRUE.
    pub exclusions: Vec<Expr>,
}

impl<T, A> Target<T, A> {
    pub fn new(relation: Oid, data: T, rules: Vec<DmlRule<A>>) -> Self {
        Self { relation, data, rules, can_set_tag: true, exclusions: Vec::new() }
    }
}

pub type Statement<'sql, T, A> = BoundStatement<'sql, Target<T, A>>;

impl<E> Rewriter<E> {
    /// Resolve views before normalizing SELECTs. Expand write actions in
    /// rule-name order and preserve the original command's affected-row tag.
    pub fn rewrite<'sql, T, A>(
        &self,
        statement: Statement<'sql, T, A>,
        mut prepare: impl FnMut(&mut Query<'sql>) -> Result<(), E>,
        mut fire: impl FnMut(&T, &BoundStatement<'sql>, Option<&Expr>, A) -> Result<Statement<'sql, T, A>, E>,
    ) -> Result<Vec<Statement<'sql, T, A>>, E> {
        let event = statement.write_kind();
        let mut expansion =
            Expansion { path: Vec::new(), visited: 0, rewriter: self, prepare: &mut prepare, fire: &mut fire };
        let mut products = Vec::with_capacity(1);
        expansion.expand(statement, true, &mut products)?;
        // Only the last unconditional INSTEAD replacement of the original
        // command type can take over the tag when the original is suppressed.
        let mut found = false;
        for product in products.iter_mut().rev() {
            let same_event = product.write_kind() == event;
            if let Some(target) = product.target_mut() {
                target.can_set_tag &= !found && same_event;
                found |= target.can_set_tag;
            }
        }
        Ok(products)
    }
}

struct Expansion<'a, E, P, F> {
    path: Vec<(Oid, Option<WriteKind>)>,
    visited: usize,
    rewriter: &'a Rewriter<E>,
    prepare: &'a mut P,
    fire: &'a mut F,
}

impl<E, P, F> Expansion<'_, E, P, F> {
    fn expand<'sql, T, A>(
        &mut self,
        statement: Statement<'sql, T, A>,
        can_set_tag: bool,
        products: &mut Vec<Statement<'sql, T, A>>,
    ) -> Result<(), E>
    where
        P: FnMut(&mut Query<'sql>) -> Result<(), E>,
        F: FnMut(&T, &BoundStatement<'sql>, Option<&Expr>, A) -> Result<Statement<'sql, T, A>, E>,
    {
        let (mut target, write) = match statement.into_write() {
            Ok(parts) => parts,
            Err(mut auxiliary) => {
                if let BoundStatement::Query(query) = &mut auxiliary {
                    (self.prepare)(query)?;
                    super::query(query);
                }
                products.push(auxiliary);
                return Ok(());
            }
        };
        let event = (target.relation, write.write_kind());
        self.rewriter.visit(&self.path, &event, &mut self.visited)?;
        let start = products.len();
        let mut keep = true;
        if !target.rules.is_empty() {
            self.path.push(event);
            for rule in std::mem::take(&mut target.rules) {
                let replaces = rule.instead && rule.condition.is_none();
                keep &= !replaces;
                for action in rule.actions {
                    let next = (self.fire)(&target.data, &write, rule.condition.as_ref(), action)?;
                    self.expand(next, can_set_tag && replaces, products)?;
                }
                if rule.instead {
                    target.exclusions.extend(rule.condition);
                }
            }
            self.path.pop();
        }
        if keep {
            // INSERT actions follow the event. UPDATE and DELETE actions need
            // the old rows and therefore precede it.
            let position = if matches!(write, BoundStatement::Insert { .. }) { start } else { products.len() };
            target.can_set_tag = can_set_tag;
            products.insert(position, write.with_target(target));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Failure;

    const REWRITER: Rewriter<Failure> = Rewriter::new(|e| e);

    fn insert(id: u32, rules: Vec<DmlRule<u32>>) -> Statement<'static, u32, u32> {
        BoundStatement::Insert { source: None, conflict_key: None, target: Target::new(Oid(id), id, rules), rows: vec![] }
    }

    fn command(product: &Statement<'_, u32, u32>) -> (u32, bool) {
        let target = product.target().unwrap();
        (target.data, target.can_set_tag)
    }

    #[test]
    fn only_active_ancestors_are_recursive() {
        let also = || DmlRule { condition: None, instead: false, actions: vec![2] };
        let root = insert(1, vec![also(), also()]);
        let products = REWRITER.rewrite(root, |_| Ok(()), |_, _, _, id| Ok(insert(id, vec![]))).ok().unwrap();
        let commands: Vec<_> = products.iter().map(command).collect();
        assert_eq!(commands, [(1, true), (2, false), (2, false)]);
        let recursive =
            REWRITER.rewrite(insert(1, vec![also()]), |_| Ok(()), |_, _, _, id| Ok(insert(id, vec![also()])));
        assert!(matches!(recursive, Err(Failure::Recursion)));
    }

    #[test]
    fn only_the_last_replacement_reports_its_count() {
        let instead =
            |action: Option<u32>| DmlRule { condition: None, instead: true, actions: action.into_iter().collect() };
        let root = insert(1, vec![instead(Some(2)), instead(Some(3)), instead(None)]);
        let products = REWRITER.rewrite(root, |_| Ok(()), |_, _, _, id| Ok(insert(id, vec![]))).ok().unwrap();
        let commands: Vec<_> = products.iter().map(command).collect();
        assert_eq!(commands, [(2, false), (3, true)]);
        let suppressed = insert(1, vec![instead(None)]);
        assert!(REWRITER.rewrite(suppressed, |_| Ok(()), |_, _, _, _| unreachable!()).ok().unwrap().is_empty());
    }

    #[test]
    fn long_acyclic_chains_stop_at_the_budget() {
        let next = |id| DmlRule { condition: None, instead: true, actions: vec![id + 1] };
        let result =
            REWRITER.rewrite(insert(1, vec![next(1)]), |_| Ok(()), |_, _, _, id| Ok(insert(id, vec![next(id)])));
        assert!(matches!(result, Err(Failure::Limit)));
    }

    #[test]
    fn update_products_precede_the_original_and_do_not_take_its_tag() {
        let rules = vec![DmlRule { condition: None, instead: false, actions: vec![2] }];
        let root =
            BoundStatement::Update { target: Target::new(Oid(1), 1, rules), source: None, filter: vec![], assignments: vec![] };
        let result = REWRITER.rewrite(root, |_| Ok(()), |_, _, _, id| Ok(insert(id, vec![]))).ok().unwrap();
        assert_eq!(result.iter().map(command).collect::<Vec<_>>(), [(2, false), (1, true)]);
    }

    #[test]
    fn a_different_event_on_the_same_relation_is_not_recursive_or_tag_eligible() {
        let rule = DmlRule { condition: None, instead: true, actions: vec![1] };
        let root = BoundStatement::Delete { target: Target::new(Oid(1), 1, vec![rule]), source: None, filter: vec![] };
        let result = REWRITER.rewrite(root, |_| Ok(()), |_, _, _, id| Ok(insert(id, vec![]))).ok().unwrap();
        assert_eq!(result.iter().map(command).collect::<Vec<_>>(), [(1, false)]);
    }
}
