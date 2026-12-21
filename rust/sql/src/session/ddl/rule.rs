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

//! Bind both the rule predicate and every action while the defining
//! session's names are still in scope. The catalog stores no SQL strings.
use super::{missing_object, Ddl, Notices, Session};
use crate::catalog::{Parameters, Snapshot};
use binding::{DmlRuleScope, StatementContext};
use catalog::{Resolver, TableName};
use query::codec::rule::{Action, Definition};

pub(super) fn drop_rule(
    ddl: &Ddl<'_>,
    resolver: Resolver<'_, '_>,
    owner: TableName<'_>,
    name: &str,
    if_exists: bool,
    notices: &mut Notices,
) -> error::Result<()> {
    use sql_error::SqlState;
    let Some(relation) = resolver.relation(owner)? else {
        if !owner.schema.is_empty() && resolver.namespace_oid(owner.schema)?.is_none() {
            return missing_object(
                "schema",
                owner.schema,
                SqlState::INVALID_SCHEMA_NAME,
                if_exists,
                notices,
            );
        }
        return missing_object("relation", owner.table, SqlState::UNDEFINED_TABLE, if_exists, notices);
    };
    match ddl.drop_rule(relation.name(), name) {
        Err(error)
            if if_exists && matches!(error.find::<catalog::Error>(), Some(catalog::Error::MissingRule(..))) =>
        {
            notices.push((SqlState::SUCCESSFUL_COMPLETION, format!("{error}, skipping")));
            Ok(())
        }
        result => result,
    }
}

impl Session {
    pub(super) fn bind_rule<'a>(
        &self,
        relation: catalog::ResolvedRelation<'a, 'a>,
        resolver: Resolver<'a, 'a>,
        syntax: parser::RuleSyntax<'a>,
        sql: &[u8],
    ) -> error::Result<catalog::RuleDefinition<TableName<'a>>> {
        let event = syntax.event;
        let owner = relation.name();
        let source = if relation.is_view() {
            crate::rows::view_metadata(&relation)?
        } else {
            relation.open()?.metadata()
        };
        let snapshot = Snapshot::new(
            |_: &catalog_types::TableName<'_>| Err(sql_error::unsupported()),
            Parameters::Simple,
            resolver,
        );
        let settings = self.compile_settings();
        let context = settings.binding(owner.schema.as_bytes(), false);
        let scope = DmlRuleScope::new(&source, event, context)?;
        let condition = syntax
            .condition
            .map(|node| scope.condition(node, context, &snapshot))
            .transpose()?;
        let mut actions = Vec::new();
        let mut targets = Vec::new();
        for node in syntax.actions {
            let target = binding::write_target(node).ok_or_else(sql_error::unsupported)?;
            if target.source.only || node.identity_override().is_some() {
                return Err(sql_error::unsupported());
            }
            let name = crate::rows::table_name((&target.source).into())?;
            let relation = resolver.relation(name)?.ok_or(catalog::Error::TableNotFound)?;
            let table = relation.open()?.metadata();
            let name = relation.name();
            let catalog =
                crate::write::write_snapshot(resolver, Parameters::Simple, &table, name.table.as_bytes());
            let context = StatementContext {
                query: scope.context(settings.binding(&table.schema, false)),
                safe_updates: false,
            };
            let statement = target
                .bind(node, sql, context, &catalog)?
                .ok_or_else(sql_error::unsupported)?;
            crate::write::validate_assignments(&table, &statement)?;
            targets.push(name);
            actions.push(Action {
                target: table.id,
                statement,
            });
        }
        Ok(catalog::RuleDefinition {
            owner: source.id,
            event,
            instead: syntax.instead,
            targets,
            body: Definition { condition, actions },
        })
    }
}
