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

use super::*;
use crate::rule::RuleDefinition;
use catalog_storage::ObjectLockMode;

impl Writer<'_> {
    /// A replacement keeps the rule OID and incoming dependencies. Only
    /// the objects referenced by the definition need to be recorded again.
    pub(super) fn store_rule(
        self,
        previous: Option<&Rewrite>,
        rule: &Rewrite,
        dependencies: Vec<crate::DependencyEdge>,
    ) -> Result<(), Error> {
        if let Some(old) = previous {
            for dependency in self.read.outgoing(ObjectAddress::rule(old.oid))? {
                self.remove(&dependency)?;
            }
        }
        self.change(previous, Some(rule))?;
        for edge in dependencies {
            self.record_dependency(edge.dependent, edge.referenced, edge.kind)?;
        }
        Ok(())
    }
}

impl CatalogEdit<'_> {
    pub fn stage_rule(
        &self,
        relation: TableName<'_>,
        name: &str,
        definition: RuleDefinition<TableName<'_>>,
        replace: bool,
    ) -> Result<(), Error> {
        check_name(name)?;
        let RuleDefinition {
            event,
            instead,
            owner: expected,
            targets,
            body,
        } = definition;
        let owner = self.lock_definition(relation, &["r", "v", "p"], ObjectLockMode::AccessExclusive)?;
        let w = self.writer();
        if owner.oid < Oid(crate::FIRST) {
            return Err(Error::UnsupportedView);
        }
        let writes = body.actions.iter().filter_map(|action| action.target()).collect::<Vec<_>>();
        if owner.oid != expected || targets.len() != writes.len() {
            return Err(Error::InvalidCatalog);
        }
        if name == crate::view::RETURN {
            return Err(Error::ReservedRuleName(relation.table.into()));
        }
        let previous = w.read.rewrite_rule(owner.oid, name)?;
        if previous.is_some() && !replace {
            return Err(Error::RuleExists(name.into(), relation.table.into()));
        }
        let returning = writes.iter().filter(|target| !target.returning.is_empty()).count();
        if returning != 0 {
            if returning > 1 || !instead || body.condition.is_some() {
                return Err(Error::UnsupportedView);
            }
            for other in w.read.children::<Rewrite>(Rewrite::RELATION_NAME_INDEX, owner.oid)? {
                if other.ev_type == event.code() && other.rulename != name {
                    let (definition, _) = w.read.rule_definition(&other)?;
                    if definition.actions.iter().any(|a| a.target().is_some_and(|t| !t.returning.is_empty())) {
                        return Err(Error::UnsupportedView);
                    }
                }
            }
        }
        for (name, action) in targets.into_iter().zip(writes) {
            let target = self.lock_definition(name, &["r", "p", "v"], ObjectLockMode::RowExclusive)?;
            if action.oid != target.oid
                || target.oid < Oid(crate::FIRST)
                || (owner.relpersistence != "t" && target.relpersistence == "t")
            {
                return Err(Error::UnsupportedView);
            }
        }
        let (ev_qual, ev_action, refs) = body
            .encode(owner.oid, event, &w.read.resolver())
            .map_err(|_| Error::UnsupportedView)?;
        self.lock_references(&refs)?;
        let (oid, ev_enabled) = match &previous {
            Some(old) => (old.oid, old.ev_enabled.clone()),
            None => (w.oid()?, "O".into()),
        };
        let rule = Rewrite {
            oid,
            rulename: name.into(),
            ev_class: owner.oid,
            ev_type: event.code().into(),
            ev_enabled,
            is_instead: instead.into(),
            ev_qual,
            ev_action,
        };
        w.store_rule(previous.as_ref(), &rule, crate::rule::dependencies(&rule, &refs)?)?;
        if owner.relhasrules == 0 {
            let mut next = owner.clone();
            next.relhasrules = 1;
            w.change(Some(&owner), Some(&next))?;
        }
        w.invalidate_relation(owner.oid)
    }

    fn alter_rule(
        &self,
        relation: TableName<'_>,
        name: &str,
        change: impl FnOnce(&mut Rewrite) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let owner = self.lock_definition(relation, &["v", "r", "p"], ObjectLockMode::AccessExclusive)?;
        let w = self.writer();
        let old = w.read.rewrite_rule(owner.oid, name)?
            .ok_or_else(|| Error::MissingRule(name.into(), relation.table.into()))?;
        if old.ev_type == "1" || owner.oid < Oid(crate::FIRST) {
            return Err(Error::ReservedRuleName(relation.table.into()));
        }
        let mut next = old.clone();
        change(&mut next)?;
        if next.rulename != name && w.read.rewrite_rule(owner.oid, &next.rulename)?.is_some() {
            return Err(Error::RuleExists(next.rulename, relation.table.into()));
        }
        w.change(Some(&old), Some(&next))?;
        w.invalidate_relation(owner.oid)
    }

    pub fn rename_rule(&self, relation: TableName<'_>, name: &str, new: &str) -> Result<(), Error> {
        check_name(new)?;
        if new == crate::view::RETURN {
            return Err(Error::ReservedRuleName(relation.table.into()));
        }
        self.alter_rule(relation, name, |rule| {
            rule.rulename = new.into();
            Ok(())
        })
    }

    pub fn set_rule_mode(&self, relation: TableName<'_>, name: &str, mode: sql_types::postgres::RuleMode) -> Result<(), Error> {
        self.alter_rule(relation, name, |rule| {
            rule.ev_enabled = mode.code().into();
            Ok(())
        })
    }

    pub fn drop_rule(&self, relation: TableName<'_>, name: &str, behavior: DropBehavior) -> Result<(), Error> {
        let owner = self.lock_definition(relation, &["v", "r", "p"], ObjectLockMode::AccessExclusive)?;
        let rule = self
            .writer()
            .read
            .rewrite_rule(owner.oid, name)?
            .ok_or_else(|| Error::MissingRule(name.into(), relation.table.into()))?;
        self.dependency_closure(&[ObjectAddress::rule(rule.oid)], behavior)?
            .apply()
    }
}
