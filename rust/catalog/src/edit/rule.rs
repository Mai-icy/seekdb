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
use crate::rule::{Action, RuleDefinition};
use catalog_storage::ObjectLockMode;
use sql_types::postgres::RuleEvent;

impl CatalogEdit<'_> {
    pub fn stage_rule(
        &self,
        relation: TableName<'_>,
        name: &str,
        definition: RuleDefinition<TableName<'_>>,
    ) -> Result<(), Error> {
        check_name(name)?;
        let RuleDefinition { event, instead, target, fields, columns: names } = definition;
        let owner = self.lock_definition(relation, &["r", "v"], ObjectLockMode::AccessExclusive)?;
        let w = self.writer();
        if owner.oid < Oid(crate::FIRST) {
            return Err(Error::UnsupportedView);
        }
        let view = owner.relkind == "v";
        for old in w.read.children::<Rewrite>(Oid(2693), owner.oid)? {
            if old.rulename == name {
                return Err(Error::RuleExists(name.into(), relation.table.into()));
            }
            if view && event != RuleEvent::Insert && old.ev_type == event.code() {
                return Err(Error::UnsupportedView);
            }
        }
        // View UPDATE still uses its existing NEW.* row projection.
        let view_update = view && event == RuleEvent::Update && !instead && target.is_some()
            && fields.is_empty() && names.is_empty();
        if view && !instead && !view_update {
            return Err(Error::UnsupportedView);
        }
        let action = if let Some(target) = target {
            if event != RuleEvent::Insert && !view_update {
                return Err(Error::UnsupportedView);
            }
            let table = self.lock_definition(target, &["r", "p"], ObjectLockMode::RowExclusive)?;
            if table.oid < Oid(crate::FIRST)
                || (owner.relpersistence != "t" && table.relpersistence == "t")
            {
                return Err(Error::UnsupportedView);
            }
            let source = w.read.attributes(owner.oid)?;
            let dest = w.read.attributes(table.oid)?;
            let fields = resolve_fields(&source, &fields)?;
            let targets = resolve_fields(&dest, &names)?;
            if fields.is_empty() || fields.len() > targets.len()
                || (!names.is_empty() && fields.len() != targets.len())
            {
                return Err(Error::UnsupportedView);
            }
            let mut seen = std::collections::BTreeSet::new();
            let mut columns = Vec::with_capacity(fields.len());
            for (field, dest) in fields.into_iter().zip(targets) {
                if !seen.insert(dest.attnum) {
                    return Err(Error::DuplicateColumn);
                }
                if dest.atttypid != field.atttypid || dest.atttypmod != field.atttypmod
                    || !field.attgenerated.is_empty() || !field.attidentity.is_empty()
                    || !dest.attgenerated.is_empty() || !dest.attidentity.is_empty()
                {
                    return Err(Error::UnsupportedView);
                }
                columns.push((field.attnum, dest.attnum));
            }
            Action::Insert { target: table.oid, columns }
        } else {
            Action::Nothing
        };
        let rule = Rewrite {
            oid: w.oid()?,
            rulename: name.into(),
            ev_class: owner.oid,
            ev_type: event.code().into(),
            ev_enabled: "O".into(),
            is_instead: instead.into(),
            ev_qual: "<>".into(),
            ev_action: action.encode(),
        };
        w.insert(&rule)?;
        for dep in action.dependencies(&rule)? {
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

fn resolve_fields<'a>(columns: &'a [Attribute], names: &[String]) -> Result<Vec<&'a Attribute>, Error> {
    let visible = columns.iter().filter(|a| a.attisdropped == 0);
    if names.is_empty() {
        return Ok(visible.collect());
    }
    names.iter().map(|name| {
        visible.clone().find(|a| &a.attname == name).ok_or(Error::MissingColumn)
    }).collect()
}
