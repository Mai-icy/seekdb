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
use query::codec::rule::{ActionTarget, Definition, Overriding};

pub(super) fn drop_rule(
    ddl: &Ddl<'_>,
    resolver: Resolver<'_, '_>,
    owner: TableName<'_>,
    name: &str,
    if_exists: bool,
    behavior: ::ddl::DropBehavior,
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
    match ddl.drop_rule(relation.name(), name, behavior) {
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
    pub(super) fn create_rule<'a>(
        &self,
        ddl: &Ddl<'_>,
        relation: catalog::ResolvedRelation<'a, 'a>,
        resolver: Resolver<'a, 'a>,
        syntax: parser::RuleSyntax<'a>,
        sql: &[u8],
        rule_name: &str,
        replace: bool,
    ) -> error::Result<()> {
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
        let images = DmlRuleScope::new(&source, event, context)?.query_images();
        let joined = syntax.actions.iter().map(|node| {
            let node = node.split_returning().0;
            let Some(base) = node.joined_target() else { return Ok(None) };
            let target = binding::write_target(base).ok_or_else(sql_error::unsupported)?;
            let name = crate::rows::table_name((&target.source).into())?;
            let relation = resolver.relation(name)?.ok_or(catalog::Error::TableNotFound)?;
            if relation.is_view() { return Err(sql_error::unsupported()) }
            let table = relation.open()?;
            let id = table.codec().columns()[table.codec().primary_slot()].id;
            let metadata = table.metadata();
            let key = metadata.columns.iter().find(|c| c.id == id && c.visibility == catalog_types::ColumnVisibility::Visible)
                .ok_or_else(sql_error::unsupported)?;
            if table.has_descendants() { return Err(sql_error::unsupported()) }
            node.joined_write(&key.name).map(Some).ok_or_else(sql_error::unsupported)
        }).collect::<error::Result<Vec<_>>>()?;
        let queries = syntax.actions.iter().map(|node| {
            let (node, _) = node.split_returning();
            if node.as_query().is_some() {
                Some(images.expand_query(node))
            } else {
                node.insert_select().filter(|_| node.insert_projection_row().is_none())
                    .map(|select| images.expand_query(select))
            }
        }).collect::<Vec<_>>();
        let mut actions = Vec::new();
        let mut targets = Vec::new();
        for ((node, select), joined) in syntax.actions.iter().zip(&queries).zip(&joined) {
            if let Some(message) = crate::notify::message(node)? {
                actions.push(query::BoundStatement::Notify(message));
                continue;
            }
            let (node, returning) = node.split_returning();
            let (node, select) = match joined {
                Some((template, select)) => (template, Some(select)),
                None => (node, select.as_ref()),
            };
            if node.as_query().is_some() {
                let tree = bind_source(resolver, select.ok_or_else(sql_error::unsupported)?, sql, images.context(context))?;
                actions.push(query::BoundStatement::Query(tree));
                continue;
            }
            let target = binding::write_target(node).ok_or_else(sql_error::unsupported)?;
            let name = crate::rows::table_name((&target.source).into())?;
            let relation = resolver.relation(name)?.ok_or(catalog::Error::TableNotFound)?;
            let table = if relation.is_view() {
                crate::rows::view_metadata(&relation)?
            } else {
                relation.open()?.metadata()
            };
            let name = relation.name();
            let statement = if let Some(select) = select {
                let tree = bind_source(resolver, select, sql, images.context(context))?;
                let types = tree.projection.iter().map(|t| t.sql_type.clone()).collect::<Vec<_>>();
                let template = if joined.is_some() {
                    node.copy_subtree()
                } else {
                    node.insert_parameter_row(types.len()).ok_or_else(sql_error::unsupported)?
                };
                let catalog = crate::write::write_snapshot(resolver, Parameters::Prepared(&types), &table, name.table.as_bytes());
                let context = StatementContext { query: settings.binding(&table.schema, false), safe_updates: false };
                let statement = target.bind(&template, sql, context, &catalog)?.ok_or_else(sql_error::unsupported)?;
                attach_source(statement, tree)?
            } else {
                let catalog = crate::write::write_snapshot(resolver, Parameters::Simple, &table, name.table.as_bytes());
                let context = StatementContext {
                    query: scope.context(settings.binding(&table.schema, false)),
                    safe_updates: false,
                };
                target.bind(node, sql, context, &catalog)?.ok_or_else(sql_error::unsupported)?
            };
            crate::write::validate_assignments(&table, &statement)?;
            let returning = if let Some(projection) = returning {
                let result = crate::write::Returning::bind(resolver, &table, name.table.as_bytes(), projection, sql, settings)?;
                result.validate_shape(&source)?;
                result.expressions
            } else {
                Vec::new()
            };
            targets.push(name);
            actions.push(statement.with_target(ActionTarget {
                oid: table.id,
                returning,
                only: target.source.only,
                overriding: node.identity_override().map(|kind| match kind {
                    parser::IdentityOverride::System => Overriding::System,
                    parser::IdentityOverride::User => Overriding::User,
                }),
            }));
        }
        ddl.create_rule(owner, rule_name, catalog::RuleDefinition {
            owner: source.id,
            event,
            instead: syntax.instead,
            targets,
            body: Definition { condition, actions },
        }, replace)
    }
}

fn bind_source<'q>(
    resolver: Resolver<'_, '_>,
    node: &'q parser::Node,
    sql: &'q [u8],
    context: binding::BindingContext<'q>,
) -> error::Result<Box<query::Query<'q>>> {
    use catalog_types::RelationLookup;
    let snapshot = Snapshot::new(|name: &catalog_types::TableName<'_>| {
        let table = crate::rows::table_name(crate::TableReference {
            schema: name.schema_explicit.then_some(name.schema),
            name: name.name,
        })?;
        let Some(relation) = resolver.relation(table)? else {
            return Ok::<_, error::Error>(RelationLookup::Missing);
        };
        let metadata = if relation.is_view() {
            crate::rows::view_metadata(&relation)?
        } else {
            relation.open()?.metadata()
        };
        Ok(RelationLookup::Table(metadata))
    }, Parameters::Simple, resolver);
    let Some(query::BoundStatement::Query(mut query)) = binding::bind_native_read(node, sql, context, &snapshot)? else {
        return Err(sql_error::unsupported());
    };
    DmlRuleScope::correlate(&mut query);
    Ok(query)
}

fn attach_source<'sql>(
    mut statement: query::BoundStatement<'sql>,
    tree: Box<query::Query<'sql>>,
) -> error::Result<query::BoundStatement<'sql>> {
    let mut result = Ok(());
    crate::write::write_expressions(&mut statement, |expr| {
        if result.is_ok() { result = bind_output(expr, &tree) }
    });
    result?;
    *statement.source_mut().ok_or_else(sql_error::unsupported)? = Some(tree);
    Ok(statement)
}

/// Keep any target coercion around the source slot, exactly as for an
/// ordinary INSERT SELECT. Prepared parameter indexes are execution-local.
fn bind_output(expr: &mut query::Expr, source: &query::Query<'_>) -> error::Result<()> {
    use query::{BoundParameter, Expr, OutputOrdinal};
    if let Expr::Parameter(BoundParameter::Prepare { index, .. } | BoundParameter::Value { index, .. }) = expr {
        let slot = *index;
        *expr = source.projection.get(slot).ok_or_else(sql_error::unsupported)?.reference(OutputOrdinal(slot));
        Ok(())
    } else {
        expr.try_for_each_child_mut(|child| bind_output(child, source))
    }
}
