// Copyright (c) 2025 OceanBase.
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

//! A stored view still exposes the columns it was defined with. Resolve each
//! view's output independently so a rule can consume columns hidden by callers.
use super::{Access, Privileges, Relation};
use crate::{write::WriteView, WriteKind};
use catalog::ResolvedRelation;
use engine::ObjectLockMode::RowExclusive;

pub(super) struct ViewWrite {
    pub base: Relation,
    pub base_reads: Option<catalog::ColumnAccess>,
    pub views: Vec<WriteView>,
    pub rules: Vec<catalog::WriteRule>,
}

pub(super) fn event(kind: &WriteKind) -> sql_types::postgres::RuleEvent {
    use sql_types::postgres::RuleEvent;
    match kind {
        WriteKind::Insert => RuleEvent::Insert,
        WriteKind::Update => RuleEvent::Update,
        WriteKind::Delete => RuleEvent::Delete,
    }
}

pub(super) fn privilege(kind: &WriteKind) -> Privileges {
    match kind {
        WriteKind::Insert => Privileges::INSERT,
        WriteKind::Update => Privileges::UPDATE,
        WriteKind::Delete => Privileges::DELETE,
    }
}

impl Access<'_> {
    pub(super) fn writable_view(
        &self,
        view: ResolvedRelation<'_, '_>,
        kind: &WriteKind,
        depth: usize,
    ) -> error::Result<ViewWrite> {
        if depth >= 64 {
            return Err(sql_error::unsupported());
        }
        let denied = |why| WriteView::denied(view.name().table, kind, why);
        let mapping = catalog::ViewMapping::analyze(view.view_query()?).map_err(denied)?;
        if !matches!(kind, WriteKind::Delete) && mapping.columns.iter().all(|c| c.target.is_err()) {
            return Err(denied(catalog::ViewMapping::NO_COLUMNS));
        }
        let source = &mapping.source;
        let name = catalog::TableName {
            schema: std::str::from_utf8(&source.schema)?,
            table: std::str::from_utf8(&source.name)?,
        };
        let (mut route, access) = self
            .locked_relation(name, RowExclusive, false, |relation| {
                if relation.oid() != source.id || relation.revision()? != source.version {
                    return Err(engine::TransactionError::Outcome(
                        error::transaction::Failure::StaleSchema,
                    )
                    .into());
                }
                if relation.is_sequence() || relation.is_system() {
                    return Err(denied(catalog::ViewMapping::NO_SOURCE));
                }
                let access = relation.column_access(
                    self.actor()?,
                    Some(view.oid()),
                    privilege(kind),
                    true,
                )?;
                let route = if relation.is_view() {
                    if relation.write_rules(event(kind), self.replica())?.iter().any(|r| r.instead && r.condition.is_none()) {
                        return Err(sql_error::unsupported());
                    }
                    self.writable_view(relation, kind, depth + 1)?
                } else {
                    if relation.has_ordinary_children() {
                        return Err(sql_error::unsupported());
                    }
                    ViewWrite {
                        // The caller's own SELECT grants govern error details,
                        // even when the view owner authorizes the write.
                        base_reads: relation.column_access(self.actor()?, None, Privileges::default(), true)?,
                        rules: relation.write_rules(event(kind), self.replica())?,
                        base: relation.open_for_write(self.path)?,
                        views: Vec::new(),
                    }
                };
                Ok((route, access))
            })?
            .ok_or(catalog::Error::TableNotFound)?;

        route
            .views
            .push(WriteView::new(&view, kind, mapping, access)?);
        // View rules refer to this layer, but the write uses physical columns.
        let mut rules = view.write_rules(event(kind), self.replica())?;
        for rule in &mut rules {
            crate::write::map_view_rule(rule, &route.views)?;
        }
        // An unconditional replacement uses the base only to read images.
        // Its own target will expand the base rules exactly once.
        if rules.iter().any(|r| r.instead && r.condition.is_none()) {
            route.rules.clear();
        }
        route.rules.extend(rules);
        Ok(route)
    }
}
