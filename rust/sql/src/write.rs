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

use binding::StatementContext;
use catalog_types::Table;
use executor::plan::write::WriteOperation;
use sql_types::SqlType;

use crate::{catalog::Snapshot, TableReference, WriteSource};

mod view;
mod rule;
mod returning;
pub(crate) use returning::{Output, Returning};
pub(crate) use rule::{expressions as write_expressions, fire_rule, map_view_rule, ReadAction};
pub(crate) use view::{WriteView, ViewCheck};

pub use binding::WriteKind;
pub use codegen::{ColumnDefault, WriteColumn};

/// A joined write needs a stable visible key. Inherited tables may have
/// overlapping keys, so one key alone cannot identify the physical row.
pub(crate) fn joined_nodes(
    resolver: catalog::Resolver<'_, '_>,
    node: &parser::Node,
) -> error::Result<Option<(parser::Node, parser::Node)>> {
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
}

/// One target can match multiple rows of the joined input. INSERT and
/// standalone query actions, in contrast, must preserve duplicates.
pub(crate) struct WriteKeys(Option<std::collections::HashSet<Vec<u8>>>);

impl WriteKeys {
    pub fn new(keyed: bool) -> Self {
        Self(keyed.then(std::collections::HashSet::new))
    }

    pub fn accept(&mut self, row: &[values::ScalarValue]) -> error::Result<bool> {
        let Some(seen) = &mut self.0 else { return Ok(true) };
        let column = row.get(..1).ok_or(catalog::Error::InvalidCatalog)?;
        let key = row_store::equality_key(column)?.ok_or(catalog::Error::InvalidCatalog)?;
        Ok(seen.insert(key))
    }
}

pub(crate) struct WriteTable<T> {
    pub rules: Vec<catalog::WriteRule>,
    pub via_view: bool,
    pub base_reads: Option<catalog::ColumnAccess>,
    pub views: Vec<WriteView>,
    pub access: Option<catalog::ColumnAccess>,
    pub virtuals: query::VirtualColumns,
    pub handle: Option<T>,
    pub catalog: Table,
    pub name: Vec<u8>,
    pub columns: Vec<WriteColumn>,
}

impl<T> WriteTable<T> {
    pub(crate) fn row_details<I: Iterator<Item = u64>>(&self, modified: impl FnOnce() -> I) -> crate::diagnostic::RowDetails {
        use crate::diagnostic::RowDetails;
        let access = if self.via_view {
            // Explicit rules need their own target mapping for diagnostics.
            if self.views.is_empty() { return RowDetails::Hidden; }
            &self.base_reads
        } else {
            &self.access
        };
        let Some(access) = access else { return RowDetails::All };
        RowDetails::restricted(access, &self.catalog.columns, modified())
    }
}

pub(crate) struct CompiledWrite<T> {
    inputs: Vec<std::sync::Arc<rule::Input>>,
    pub details: crate::diagnostic::RowDetails,
    pub table: T,
    pub kind: WriteKind,
    operation: WriteOperation,
    checks: Vec<ViewCheck>,
    parameter_types: std::collections::BTreeMap<usize, SqlType>,
}

pub fn prepare_write<T>(
    resolver: ::catalog::Resolver<'_, '_>,
    statement: WriteSource<'_>, parameters: crate::catalog::Parameters<'_>,
    resolve: impl FnOnce(TableReference<'_>, &WriteKind) -> error::Result<WriteTable<T>>,
) -> error::Result<CompiledWrite<T>> {
    let (statement, _) = analyze_write(resolver, statement, parameters, resolve)?;
    // Single-operation consumers (trigger programs and inherited children)
    // cannot run an independently rewritten command list.
    let (target, bound) = statement.into_write().map_err(|_| sql_error::unsupported())?;
    if !target.rules.is_empty() {
        return Err(sql_error::unsupported());
    }
    plan_write(resolver, *target.data, bound, target.exclusions)
}

pub(crate) struct WriteTarget<T> {
    table: WriteTable<T>,
    checks: Vec<ViewCheck>,
    inputs: Vec<std::sync::Arc<rule::Input>>,
    parameters: usize,
    pub(crate) uses_input: bool,
    pub(crate) returning: Option<Returning>,
}

type Statement<T> = rewrite::Statement<'static, Box<WriteTarget<T>>, catalog::RuleAction>;

fn statement<T>(
    mut table: WriteTable<T>,
    checks: Vec<ViewCheck>,
    write: query::BoundStatement<'static>,
    parameters: usize,
) -> Statement<T> {
    let rules = std::mem::take(&mut table.rules).into_iter().map(|r| rewrite::DmlRule {
        instead: r.instead, condition: r.condition, actions: r.actions,
    }).collect();
    // A view rule may legitimately write back to its own base.
    let relation = table.views.last().map_or(table.catalog.id, |view| view.metadata.id);
    let data = Box::new(WriteTarget { table, checks, inputs: Vec::new(), parameters, uses_input: true, returning: None });
    write.with_target(rewrite::Target::new(relation, data, rules))
}

/// Ordinary writes and stored actions bind against the same target lookup.
pub(crate) fn write_snapshot<'a>(
    resolver: catalog::Resolver<'a, 'a>,
    parameters: crate::catalog::Parameters<'a>,
    input: &'a Table,
    table_name: &'a [u8],
) -> Snapshot<'a, impl FnMut(&catalog_types::TableName<'_>) -> error::Result<catalog_types::RelationLookup> + 'a> {
    Snapshot::new(move |name: &catalog_types::TableName<'_>| {
        let matches = catalog_types::name_matches(true, &input.schema, name.schema)
            && catalog_types::name_matches(true, table_name, name.name);
        Ok::<_, error::Error>(if matches {
            catalog_types::RelationLookup::Table(input.clone())
        } else {
            catalog_types::RelationLookup::Missing
        })
    }, parameters, resolver)
}

pub(crate) fn bind_conflict(
    resolver: catalog::Resolver<'_, '_>,
    node: &parser::Node,
    table: &Table,
    target: &binding::WriteTarget<'_>,
    bound: &mut query::BoundStatement<'_>,
) -> error::Result<()> {
    let Some(name) = node.conflict_key() else { return Ok(()) };
    let query::BoundStatement::Insert { conflict_key, .. } = bound else { return Err(sql_error::unsupported()) };
    let relation = resolver.relation(crate::rows::table_name((&target.source).into())?)?
        .ok_or(catalog::Error::TableNotFound)?;
    if relation.is_view() { return Err(sql_error::unsupported()) }
    let storage = relation.open()?;
    let key = storage.codec().columns()[storage.codec().primary_slot()].id;
    if !table.columns.iter().any(|c| c.id == key && c.name == name && c.visibility == catalog_types::ColumnVisibility::Visible) {
        return Err(sql_error::unsupported());
    }
    *conflict_key = Some(query::CatalogColumnId(key));
    Ok(())
}

pub(crate) fn validate_assignments(table: &Table, bound: &query::BoundStatement) -> error::Result<()> {
    // Binding preserves assignment order. PostgreSQL rejects a second
    // assignment to the same column once the full statement is resolved.
    if let query::BoundStatement::Update { assignments, .. } = bound {
        let mut seen = std::collections::HashSet::new();
        for assignment in assignments {
            let id = assignment.column.0;
            if !seen.insert(id) {
                return Err(duplicate_assignment(table, id));
            }
        }
    }
    Ok(())
}

pub(crate) fn analyze_write<T>(
    resolver: ::catalog::Resolver<'_, '_>,
    source: WriteSource<'_>, parameters: crate::catalog::Parameters<'_>,
    resolve: impl FnOnce(TableReference<'_>, &WriteKind) -> error::Result<WriteTable<T>>,
) -> error::Result<(Statement<T>, Vec<Option<SqlType>>)> {
    let WriteSource { node, source, settings } = source;
    let target = binding::write_target(node).ok_or_else(sql_error::unsupported)?;
    let table = resolve((&target.source).into(), &target.kind)?;
    let input = table.views.last().map_or(&table.catalog, |v| &v.metadata);
    let context = StatementContext {
        query: settings.binding(&input.schema, false),
        safe_updates: false,
    };
    let (mut bound, types) = {
        let snapshot = write_snapshot(resolver, parameters, input, &table.name);
        let bound = target.bind(node, source, context, &snapshot)?.ok_or_else(sql_error::unsupported)?;
        // INSTEAD can discard every use of a parameter. Keep the input
        // signature even if none of the resulting commands refers to it.
        let types = match parameters {
            crate::catalog::Parameters::Prepared(hints) if !table.rules.is_empty() => {
                use binding::catalog::Builtins;
                hints.iter().enumerate().map(|(i, hint)| {
                    hint.clone().or_else(|| snapshot.parameter_inference().get(i))
                }).collect()
            }
            _ => Vec::new(),
        };
        (bound, types)
    };
    bind_conflict(resolver, node, input, &target, &mut bound)?;
    if let Some(access) = &table.access {
        check_write_columns(access, &bound)?;
    }
    let checks = prepare_target(resolver, &table, &mut bound, node.identity_override())?;
    Ok((statement(table, checks, bound, types.len()), types))
}

fn prepare_target<T>(
    resolver: catalog::Resolver<'_, '_>,
    table: &WriteTable<T>,
    bound: &mut query::BoundStatement,
    overriding: Option<parser::IdentityOverride>,
) -> error::Result<Vec<ViewCheck>> {
    let mut checks = view::ViewChecks::default();
    if matches!(&*bound, query::BoundStatement::Insert { conflict_key: Some(_), .. })
        && (!table.views.is_empty() || !table.rules.is_empty())
    {
        return Err(sql_error::unsupported());
    }
    let mut layers = table.views.iter().rev().peekable();
    while let Some(view) = layers.next() {
        let destination = layers.peek().map_or(&table.catalog, |v| &v.metadata);
        view.project(resolver, destination, bound, &mut checks)?;
    }
    let checks = checks.compile(&table.columns, &table.virtuals, resolver)?;
    if table.columns.iter().any(|column| matches!(column.default, ColumnDefault::Identity { .. })) {
        apply_identity_override(table, bound, overriding)?;
    }
    validate_assignments(&table.catalog, bound)?;
    Ok(checks)
}

pub(crate) fn plan_write<T>(
    resolver: catalog::Resolver<'_, '_>,
    target: WriteTarget<T>,
    mut bound: query::BoundStatement,
    exclusions: Vec<query::Expr>,
) -> error::Result<CompiledWrite<T>> {
    let WriteTarget { table, checks, inputs, .. } = target;
    let conditions = rule::exclude(resolver, &table, &mut bound, exclusions)?;
    let kind = bound.write_kind().ok_or_else(sql_error::unsupported)?;
    let details = table.row_details(|| {
        let assignments = match &bound {
            query::BoundStatement::Insert { rows, .. } => rows.first().map(Vec::as_slice).unwrap_or_default(),
            query::BoundStatement::Update { assignments, .. } => assignments.as_slice(),
            query::BoundStatement::Delete { .. } | query::BoundStatement::Query(_) | query::BoundStatement::Notify(_) => &[],
        };
        assignments.iter().map(|a| a.column.0)
    });
    rewrite::expand_write(&mut bound, &table.virtuals);
    let codegen::LoweredWrite { mut operation, parameter_types } = codegen::plan_write(bound, &table.columns)?;
    if let WriteOperation::Insert { exclude, .. } = &mut operation {
        *exclude = conditions;
    }
    // Lowering instantiates only defaults that a VALUES row or an explicit
    // DEFAULT assignment actually uses. An overridden default needs no grant.
    for column in &table.columns {
        if let ColumnDefault::Expression { value, program } = &column.default {
            if program.get().is_some() {
                for oid in value.called_functions() {
                    resolver.require_execute(oid)?;
                }
            }
        }
    }
    Ok(CompiledWrite {
        inputs,
        checks,
        details,
        table: table.handle.ok_or(catalog::Error::InvalidCatalog)?,
        kind,
        operation,
        parameter_types,
    })
}

fn duplicate_assignment(table: &Table, id: u64) -> error::Error {
    let Some(column) = table.columns.iter().find(|c| c.id == id) else {
        return sql_error::invalid_row();
    };
    let name = String::from_utf8_lossy(&column.name);
    sql_error::Diagnostic::error(
        sql_error::SqlState::SYNTAX_ERROR,
        format!(r#"multiple assignments to same column "{name}""#),
    ).into()
}

/// Check the statement's own references before expanding generated
/// expressions or filling omitted columns with defaults.
fn check_write_columns(access: &catalog::ColumnAccess, write: &query::BoundStatement) -> error::Result<()> {
    use sql_types::postgres::acl::Privileges;
    let mut reads = std::collections::BTreeSet::new();
    let filter = match write {
        query::BoundStatement::Query(_) | query::BoundStatement::Notify(_) => return Err(sql_error::unsupported()),
        query::BoundStatement::Insert { rows, conflict_key, .. } => {
            if let Some(key) = conflict_key { access.require(key.0, Privileges::SELECT)? }
            for assignment in rows.iter().flatten() {
                access.require(assignment.column.0, Privileges::INSERT)?;
            }
            return Ok(());
        }
        query::BoundStatement::Update { filter, assignments, .. } => {
            for assignment in assignments {
                access.require(assignment.column.0, Privileges::UPDATE)?;
                for expr in assignment.value.expressions() {
                    expr.read_columns(&mut reads);
                }
            }
            filter
        }
        query::BoundStatement::Delete { filter, .. } => filter,
    };
    for predicate in filter {
        predicate.for_each_child(|expr| {
            expr.read_columns(&mut reads);
        });
    }
    for id in reads {
        access.require(id, Privileges::SELECT)?;
    }
    Ok(())
}

fn apply_identity_override<T>(
    table: &WriteTable<T>, write: &mut query::BoundStatement, overriding: Option<parser::IdentityOverride>,
) -> error::Result<()> {
    let insert = matches!(write, query::BoundStatement::Insert { .. });
    let check = |assignment: &mut query::Assignment| -> error::Result<()> {
        if !matches!(assignment.value, query::AssignmentValue::Default) {
            let slot = table.columns.iter().position(|c| c.id == assignment.column.0)
                .ok_or_else(sql_error::invalid_row)?;
            if let ColumnDefault::Identity { always } = table.columns[slot].default {
                match overriding {
                    Some(parser::IdentityOverride::User) => {
                        assignment.value = query::AssignmentValue::Default;
                        return Ok(());
                    }
                    Some(parser::IdentityOverride::System) => return Ok(()),
                    None if !always => return Ok(()),
                    None => {}
                }
                let column = table.catalog.columns.iter().find(|c| c.id == assignment.column.0)
                    .ok_or_else(sql_error::invalid_row)?;
                let name = String::from_utf8_lossy(&column.name);
                let message = if insert {
                    format!(r#"cannot insert a non-DEFAULT value into column "{name}""#)
                } else {
                    format!(r#"column "{name}" can only be updated to DEFAULT"#)
                };
                let mut report = sql_error::Diagnostic::error(sql_error::SqlState::GENERATED_ALWAYS, message);
                report.detail = Some(format!(r#"Column "{name}" is an identity column defined as GENERATED ALWAYS."#));
                if insert {
                    report.hint = Some("Use OVERRIDING SYSTEM VALUE to override.".into());
                }
                return Err(report.into());
            }
        }
        Ok(())
    };
    match write {
        query::BoundStatement::Query(_) | query::BoundStatement::Notify(_) => return Err(sql_error::unsupported()),
        query::BoundStatement::Insert { rows, .. } => rows.iter_mut().flatten().try_for_each(check),
        query::BoundStatement::Update { assignments, .. } => assignments.iter_mut().try_for_each(check),
        query::BoundStatement::Delete { .. } => Ok(()),
    }
}

impl<T> CompiledWrite<T> {
    /// PostgreSQL counts rows matched by UPDATE even when no value changed.
    pub(crate) fn affected(&self, (matched, changed): (u64, u64)) -> u64 {
        match self.kind {
            WriteKind::Update => matched,
            WriteKind::Insert | WriteKind::Delete => changed,
        }
    }

    pub fn parameter_types(&self, count: usize) -> Vec<Option<SqlType>> {
        (0..count).map(|slot| self.parameter_types.get(&slot).cloned()).collect()
    }

    pub fn execute(
        &self, writer: &mut crate::rows::Writer<'_>, storage: &catalog::Relation, parameters: &[values::ScalarValue],
        eval: scalar::EvalContext<'_>, control: executor::ExecContext<'_>,
    ) -> error::Result<(u64, u64)> {
        self.execute_with_access(None, None, writer, storage, parameters, eval, control)
    }

    pub(crate) fn execute_with_access(
        &self, access: Option<&crate::rows::Access<'_>>, output: Option<&Output>, writer: &mut crate::rows::Writer<'_>,
        storage: &catalog::Relation, parameters: &[values::ScalarValue],
        eval: scalar::EvalContext<'_>, control: executor::ExecContext<'_>,
    ) -> error::Result<(u64, u64)> {
        rule::execute(&self.inputs, access, parameters, writer, eval, control, &|writer, parameters| {
            let mut rows = writer.statement(&self.checks, eval);
            rows.returning = output.map(|out| (out, parameters, eval));
            executor::execute_write(&self.operation, parameters, &mut rows, storage, eval, control)
        })
    }
}
