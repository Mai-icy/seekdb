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

impl CatalogEdit<'_> {
    pub fn stage_rule(
        &self,
        relation: TableName<'_>,
        name: &str,
        definition: RuleDefinition<TableName<'_>>,
    ) -> Result<(), Error> {
        check_name(name)?;
        let RuleDefinition {
            event,
            instead,
            owner: expected,
            targets,
            body,
        } = definition;
        let owner = self.lock_definition(relation, &["r", "v"], ObjectLockMode::AccessExclusive)?;
        let w = self.writer();
        if owner.oid < Oid(crate::FIRST) {
            return Err(Error::UnsupportedView);
        }
        if owner.oid != expected || targets.len() != body.actions.len() {
            return Err(Error::InvalidCatalog);
        }
        for old in w.read.children::<Rewrite>(Oid(2693), owner.oid)? {
            if old.rulename == name {
                return Err(Error::RuleExists(name.into(), relation.table.into()));
            }
        }
        for (name, action) in targets.into_iter().zip(&body.actions) {
            let target = self.lock_definition(name, &["r", "p"], ObjectLockMode::RowExclusive)?;
            if target.oid != action.target
                || target.oid < Oid(crate::FIRST)
                || (owner.relpersistence != "t" && target.relpersistence == "t")
            {
                return Err(Error::UnsupportedView);
            }
        }
        let (ev_qual, ev_action, refs) = body
            .encode(owner.oid, event, &w.read.resolver())
            .map_err(|_| Error::UnsupportedView)?;
        let rule = Rewrite {
            oid: w.oid()?,
            rulename: name.into(),
            ev_class: owner.oid,
            ev_type: event.code().into(),
            ev_enabled: "O".into(),
            is_instead: instead.into(),
            ev_qual,
            ev_action,
        };
        w.insert(&rule)?;
        for dep in crate::rule::dependencies(&rule, &refs)? {
            w.record_dependency(dep.dependent, dep.referenced, dep.kind)?;
        }
        if owner.relhasrules == 0 {
            let mut next = owner.clone();
            next.relhasrules = 1;
            w.change(Some(&owner), Some(&next))?;
        }
        w.invalidate_relation(owner.oid)
    }

    pub fn drop_rule(&self, view: TableName<'_>, name: &str) -> Result<(), Error> {
        let owner = self.lock_definition(view, &["v", "r"], ObjectLockMode::AccessExclusive)?;
        let w = self.writer();
        let rule = w
            .read
            .lookup::<Rewrite>(Oid(2693), &relation_name_key(owner.oid, name))?
            .ok_or_else(|| Error::MissingRule(name.into(), view.table.into()))?;
        self.dependency_closure(&[ObjectAddress::rule(rule.oid)], DropBehavior::Restrict)?
            .apply()
    }
}
