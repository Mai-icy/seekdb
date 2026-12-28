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

//! Move simple single-relation WHERE terms to their base inputs. Keep the
//! column identities in the enclosing join scope until physical slot binding.

use super::predicate::{join_key, restriction};
use super::{disjunction, PlanRule};
use crate::{logical_plan::join::Spine, JoinScope, LogicalPlan, Unsupported};

pub struct PredicatePushDown;

impl PlanRule for PredicatePushDown {
    fn rewrite(&self, node: &mut LogicalPlan<'_>) -> Result<(), Unsupported> {
        let LogicalPlan::Project {
            join_scope, input, ..
        } = node
        else {
            return Ok(());
        };
        let n = match join_scope {
            // The two-input comma planner compares both orientations,
            // including point lookups that need the complete WHERE list.
            JoinScope::Fixed | JoinScope::Comma(2) => return Ok(()),
            JoinScope::Explicit(n) | JoinScope::Comma(n) => *n,
        };
        let LogicalPlan::Filter {
            input: tree,
            predicates,
        } = input.as_mut()
        else {
            return Ok(());
        };
        // Never move a predicate past a volatile or potentially throwing
        // condition. Validate the entire chain before moving the first term.
        if predicates.iter().all(join_key) || !predicates.iter().all(|p| disjunction::safe(p, n)) {
            return Ok(());
        }
        let Some(mut spine) = Spine::borrow(tree, n) else {
            return Ok(());
        };
        // Composite keys need joint estimates. Keep their fixed columns
        // visible to the foreign-key path instead of costing each key alone.
        if !(predicates.iter().any(join_key) || spine.joins.iter().any(|on| !on.is_empty()))
            || spine
                .joins
                .iter()
                .any(|on| on.len() > 1 || !on.iter().all(join_key))
            || spine
                .tables
                .iter()
                .any(|t| !matches!(t, LogicalPlan::Scan { .. }))
        {
            return Ok(());
        }
        let mut push = |slot: usize, term| {
            let leaf = &mut *spine.tables[slot];
            if let LogicalPlan::Filter { predicates, .. } = leaf {
                predicates.push(term);
            } else {
                *leaf = LogicalPlan::Filter {
                    input: Box::new(std::mem::replace(leaf, LogicalPlan::OneRow)),
                    predicates: vec![term],
                };
            }
        };
        for term in std::mem::take(predicates) {
            if let Some(slot) = restriction(&term) {
                push(slot, term);
            } else if let Some(residual) = disjunction::push(term, &mut push) {
                predicates.push(residual);
            }
        }
        if predicates.is_empty() {
            **input = std::mem::replace(tree.as_mut(), LogicalPlan::OneRow);
        }
        Ok(())
    }
}
