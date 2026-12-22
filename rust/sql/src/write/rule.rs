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

//! A rule product executes with its own target tuple. Capture OLD/NEW
//! as extra typed inputs so target columns never alias the source tuple.
use super::{ColumnDefault, Statement, WriteTable, WriteTarget, WriteView};
use crate::rows::{Access, BindingId, Writer};
use executor::{plan::write::WriteRows, ExecContext};
use query::{
    codec::rule::{NEW, TARGET},
    Assignment, AssignmentValue, BoundParameter, BoundStatement, CatalogColumnId, ColumnIdentity, ColumnRef, Expr,
    Predicate, Var,
};
use scalar::{EvalContext, PhysicalExpr, Truth};
use std::sync::Arc;
use values::ScalarValue;

type Program = Arc<PhysicalExpr>;

pub(super) struct Projection {
    condition: Option<Program>,
    values: Vec<Program>,
}

pub(super) enum Input {
    Values(Vec<Projection>),
    Query { plan: Box<crate::CompiledQuery<BindingId, catalog::Oid>>, keyed: bool },
    Scan {
        source: catalog::Relation,
        rows: WriteRows,
        projection: Projection,
    },
}

pub(crate) fn expressions(write: &mut BoundStatement, mut visit: impl FnMut(&mut Expr)) {
    let mut assignments = |a: &mut Assignment| {
        for expr in a.value.expressions_mut() {
            visit(expr);
        }
    };
    let filter = match write {
        BoundStatement::Query(_) | BoundStatement::Notify(_) => return,
        BoundStatement::Insert { rows, .. } => {
            rows.iter_mut().flatten().for_each(assignments);
            return;
        }
        BoundStatement::Update {
            assignments: items,
            filter,
            ..
        } => {
            items.iter_mut().for_each(&mut assignments);
            filter
        }
        BoundStatement::Delete { filter, .. } => filter,
    };
    for predicate in filter {
        predicate.for_each_child_mut(&mut visit);
    }
}

pub(crate) fn map_view_rule(rule: &mut catalog::WriteRule, views: &[WriteView]) -> error::Result<()> {
    let mut failure = None;
    let mut map = |expr: &mut Expr, depth: usize| {
        expr.substitute_columns(&mut |mut var, levels| {
            if levels != depth || var.relation == TARGET {
                return None;
            }
            let mut id = var.catalog_id()?.0;
            for layer in views.iter().rev() {
                match layer.target(id, false) {
                    Ok(next) => id = next,
                    Err(err) => {
                        failure = Some(err);
                        return None;
                    }
                }
            }
            var.identity = ColumnIdentity::Catalog(CatalogColumnId(id));
            let value = ColumnRef::Column(var);
            Some(if depth == 0 { Expr::Column(value) } else { Expr::OuterColumn { levels, value } })
        })
    };
    if let Some(expr) = &mut rule.condition {
        map(expr, 0);
    }
    for action in &mut rule.actions {
        match action {
            catalog::RuleAction::Notify(_) => {}
            catalog::RuleAction::Query { tree, .. } => query::codec::rule::source_expressions(tree, 1, &mut map),
            catalog::RuleAction::Write(action) => {
                expressions(&mut action.statement, |expr| map(expr, 0));
                if let Some(query) = action.statement.source_mut().and_then(Option::as_mut) {
                    query::codec::rule::source_expressions(query, 1, &mut map);
                }
            }
        }
    }
    failure.map_or(Ok(()), Err)
}

/// NEW uses the bound assignment, then the old value for unchanged UPDATE
/// columns, or the source column default for INSERT and explicit DEFAULT.
fn image<T>(table: &WriteTable<T>, row: &[Assignment], insert: bool, mut var: Var) -> error::Result<Expr> {
    let id = var.catalog_id().ok_or(catalog::Error::InvalidCatalog)?;
    let new = var.relation == NEW;
    var.relation = TARGET;
    let value = if new {
        row.iter().find(|a| a.column == id).map(|a| &a.value)
    } else {
        None
    };
    let mut expr = match value {
        Some(AssignmentValue::Scalar(e)) => e.clone(),
        Some(AssignmentValue::ArrayElements(edits)) => {
            // As in execute_write, evaluate every subscript and value on OLD.
            // A subscripted INSERT starts with a null array.
            let return_type = var.column_type.sql_type.clone();
            let base = if insert { Expr::Null } else { Expr::Column(ColumnRef::Column(var)) };
            let operands = std::iter::once(base).chain(edits.as_flattened().iter().cloned()).collect();
            Expr::Call {
                function: query::Function::ArrayAssignment { max_bytes: engine::MAX_ROW_BYTES },
                sql: None,
                operands,
                return_type,
                nullable: true,
            }
        }
        None if !insert => Expr::Column(ColumnRef::Column(var)),
        _ => {
            let col = table
                .columns
                .iter()
                .find(|c| c.id == id.0)
                .ok_or(catalog::Error::InvalidCatalog)?;
            match &col.default {
                ColumnDefault::Expression { value, .. } => (**value).clone(),
                ColumnDefault::Absent => Expr::Null,
                _ => return Err(sql_error::unsupported()),
            }
        }
    };
    table.virtuals.expand_row(&mut expr);
    Ok(expr)
}

fn predicate<T>(
    table: &WriteTable<T>,
    row: &[Assignment],
    insert: bool,
    mut condition: Expr,
) -> error::Result<Expr> {
    let mut failure = None;
    condition.substitute_columns(&mut |var, _| match image(table, row, insert, var) {
        Ok(expr) => Some(expr),
        Err(err) => {
            failure = Some(err);
            None
        }
    });
    if let Some(err) = failure {
        return Err(err);
    }
    Ok(condition)
}

fn authorize(resolver: catalog::Resolver<'_, '_>, expr: &Expr) -> error::Result<()> {
    for oid in expr.called_functions() {
        resolver.require_execute(oid)?;
    }
    Ok(())
}

pub(super) fn exclude<T>(
    resolver: catalog::Resolver<'_, '_>,
    table: &WriteTable<T>,
    write: &mut BoundStatement,
    tests: Vec<Expr>,
) -> error::Result<Vec<Vec<Program>>> {
    if tests.is_empty() {
        return Ok(Vec::new());
    }
    let (filter, assignments): (_, &[Assignment]) = match write {
        BoundStatement::Query(_) | BoundStatement::Notify(_) => return Err(sql_error::unsupported()),
        BoundStatement::Insert { rows, .. } => {
            return rows
                .iter()
                .map(|row| {
                    tests
                        .iter()
                        .map(|test| {
                            let expr = predicate(table, row, true, test.clone())?;
                            authorize(resolver, &expr)?;
                            Ok(codegen::row_expression(&expr, &[])?)
                        })
                        .collect()
                })
                .collect()
        }
        BoundStatement::Update { assignments, filter, .. } => (filter, assignments),
        BoundStatement::Delete { filter, .. } => (filter, &[]),
    };
    for test in tests {
        let expr = predicate(table, assignments, false, test)?;
        authorize(resolver, &expr)?;
        // A conditional INSTEAD suppresses only TRUE, including under SQL NULL.
        filter.push(Predicate::Not(Expr::Coalesce {
            operands: Box::new([expr, Expr::Boolean(false)]),
            return_type: sql_types::Oid::BOOL.sql_type(),
            nullable: false,
        }));
    }
    Ok(Vec::new())
}

fn bind_slots(expr: &mut Expr, offset: usize) {
    if let Expr::OutputRef { index, return_type: Some(ty), .. } = expr {
        *expr = Expr::Parameter(BoundParameter::Value { index: offset + index.0, parameter_type: ty.clone() });
    } else {
        expr.for_each_child_mut(|child| bind_slots(child, offset));
    }
}

pub(crate) fn fire_rule(
    access: &Access<'_>,
    parent: &WriteTarget<BindingId>,
    write: &BoundStatement,
    condition: Option<&Expr>,
    rule: catalog::RuleAction,
    reads: &mut std::collections::VecDeque<ReadAction>,
) -> error::Result<Statement<BindingId>> {
    let resolver = access.resolver()?;
    let mut references: Vec<Var> = Vec::new();
    let mut capture = |var: Var| {
        if var.relation == TARGET {
            return None;
        }
        let index = references.iter().position(|v| v == &var).unwrap_or_else(|| {
            references.push(var.clone());
            references.len() - 1
        });
        Some(Expr::Parameter(BoundParameter::Value {
            index: parent.parameters + index,
            parameter_type: var.column_type.sql_type,
        }))
    };
    let mut correlate = |query: &mut query::Query<'_>| {
        query::codec::rule::source_expressions(query, 1, &mut |expr, depth| {
            expr.substitute_columns(&mut |var, levels| {
                if levels == depth { capture(var) } else { None }
            });
        });
    };
    let rule = match rule {
        catalog::RuleAction::Notify(message) => return Ok(BoundStatement::Notify(message)),
        catalog::RuleAction::Query { owner, mut tree } => {
            correlate(&mut tree);
            let (inputs, uses_input) = event_inputs(access, parent, write, condition, &references)?;
            reads.push_back(ReadAction { owner, inputs, uses_input });
            return Ok(BoundStatement::Query(tree));
        }
        catalog::RuleAction::Write(rule) => rule,
    };
    let table = access.rule_target(&rule)?;
    let mut action = rule.statement;
    let keyed = !matches!(action, BoundStatement::Insert { .. });
    let source = action.source_mut().and_then(Option::take);
    let query = source.map(|mut source| {
        correlate(&mut source);
        crate::select::plan_rule_source(access, source, rule.owner)
    }).transpose()?;
    let mut calls = std::collections::BTreeSet::new();
    expressions(&mut action, |expr| {
        calls.extend(expr.called_functions());
        expr.substitute_columns(&mut |var, _| capture(var));
    });
    for oid in calls {
        resolver.require_execute(oid)?;
    }
    if let Some(grants) = &table.access {
        super::check_write_columns(grants, &action)?;
    }
    let dependent = !references.is_empty() || condition.is_some();
    let mut width = if dependent { parent.parameters + references.len() } else { 0 };
    if let Some(plan) = &query {
        expressions(&mut action, |expr| bind_slots(expr, width));
        width += plan.columns().len();
    }
    let overriding = rule.overriding.map(|kind| match kind {
        query::codec::rule::Overriding::User => parser::IdentityOverride::User,
        query::codec::rule::Overriding::System => parser::IdentityOverride::System,
    });
    let checks = super::prepare_target(resolver, &table, &mut action, overriding)?;
    let mut next = super::statement(table, checks, action, width);
    let target = &mut next.target_mut().ok_or(catalog::Error::InvalidCatalog)?.data;
    if let Some(returning) = &parent.returning {
        if !rule.returning.is_empty() {
            target.returning = Some(returning.replace(&parent.table, &rule.returning)?);
        }
    }
    (target.inputs, target.uses_input) = event_inputs(access, parent, write, condition, &references)?;
    if let Some(plan) = query {
        target.inputs.push(Arc::new(Input::Query { plan: Box::new(plan), keyed }));
    }
    Ok(next)
}

fn event_inputs(
    access: &Access<'_>,
    parent: &WriteTarget<BindingId>,
    write: &BoundStatement,
    condition: Option<&Expr>,
    references: &[Var],
) -> error::Result<(Vec<Arc<Input>>, bool)> {
    // An independent action runs once even when the input is empty.
    if references.is_empty() && condition.is_none() {
        return Ok((Vec::new(), false));
    }
    let resolver = access.resolver()?;
    let source = &parent.table;
    let columns: Vec<_> = source.columns.iter().map(|c| c.id).collect();
    let project = |row: &[Assignment], insert| -> error::Result<Projection> {
        let condition = condition
            .cloned()
            .map(|test| -> error::Result<_> {
                let expr = predicate(source, row, insert, test)?;
                authorize(resolver, &expr)?;
                Ok(codegen::row_expression(&expr, &columns)?)
            })
            .transpose()?;
        let mut values = Vec::with_capacity(references.len());
        for var in references {
            let expr = image(source, row, insert, var.clone())?;
            authorize(resolver, &expr)?;
            values.push(codegen::row_assignment(
                &expr,
                &columns,
                var.column_type.sql_type.clone(),
            )?);
        }
        Ok(Projection { condition, values })
    };
    let input = match write {
        BoundStatement::Query(_) | BoundStatement::Notify(_) => return Err(sql_error::unsupported()),
        BoundStatement::Insert { rows, .. } => {
            Input::Values(rows.iter().map(|r| project(r, true)).collect::<error::Result<_>>()?)
        }
        BoundStatement::Update { filter, .. } | BoundStatement::Delete { filter, .. } => {
            let assignments = match write {
                BoundStatement::Update { assignments, .. } => assignments.as_slice(),
                _ => &[],
            };
            let table = access.resolve(&source.handle.ok_or(catalog::Error::InvalidCatalog)?)?;
            let mut filter = filter.clone();
            for test in &mut filter {
                test.substitute_columns(&mut |v, levels| source.virtuals.expand(v, levels));
            }
            let primary = source.columns.iter().find(|c| c.primary).map(|c| c.id);
            let rows = codegen::plan_write_scan(&filter, &columns, primary)?;
            Input::Scan {
                source: table,
                rows,
                projection: project(assignments, false)?,
            }
        }
    };
    let mut inputs = parent.inputs.clone();
    inputs.push(Arc::new(input));
    Ok((inputs, parent.uses_input))
}

pub(crate) struct ReadAction {
    owner: catalog::Oid,
    inputs: Vec<Arc<Input>>,
    pub(crate) uses_input: bool,
}

impl ReadAction {
    pub(crate) fn plan(mut self, access: &Access<'_>, query: Box<query::Query<'static>>) -> error::Result<Self> {
        let plan = crate::select::plan_rule_source(access, query, self.owner)?;
        self.inputs.push(Arc::new(Input::Query { plan: Box::new(plan), keyed: false }));
        Ok(self)
    }

    pub(crate) fn run(&self, access: &Access<'_>, writer: &mut Writer<'_>, values: &[ScalarValue],
        eval: EvalContext<'_>, control: ExecContext<'_>) -> error::Result<()> {
        // A rule's auxiliary query has no client result or command tag.
        execute(&self.inputs, Some(access), values, writer, eval, control, &|_, _| Ok((0, 0)))?;
        Ok(())
    }
}

pub(super) fn execute(
    inputs: &[Arc<Input>],
    access: Option<&Access<'_>>,
    parameters: &[ScalarValue],
    writer: &mut Writer<'_>,
    eval: EvalContext<'_>,
    control: ExecContext<'_>,
    run: &impl Fn(&mut Writer<'_>, &[ScalarValue]) -> error::Result<(u64, u64)>,
) -> error::Result<(u64, u64)> {
    let Some((input, rest)) = inputs.split_first() else {
        return run(writer, parameters);
    };
    let mut totals = (0, 0);
    let mut args = parameters.to_vec();
    let mut project = |writer: &mut Writer<'_>, plan: &Projection, row: &[ScalarValue]| -> error::Result<()> {
        control.check()?;
        if let Some(test) = &plan.condition {
            if test
                .evaluate_with_values(row, parameters, eval)?
                .truth()
                .map_err(scalar::Error::from)?
                != Truth::True
            {
                return Ok(());
            }
        }
        args.truncate(parameters.len());
        for value in &plan.values {
            args.push(value.evaluate_with_values(row, parameters, eval)?);
        }
        let (matched, changed) = execute(rest, access, &args, writer, eval, control, run)?;
        totals.0 += matched;
        totals.1 += changed;
        Ok(())
    };
    match input.as_ref() {
        Input::Query { plan, keyed } => {
            let mut seen = std::collections::HashSet::new();
            let reader = access.ok_or_else(sql_error::unsupported)?;
            plan.execute(parameters, reader, control, eval, |mut batches| {
                while let Some(batch) = batches.next_batch(std::num::NonZeroUsize::new(64).unwrap())? {
                    for row in batch {
                        control.check()?;
                        // PostgreSQL modifies a target row at most once in a joined write.
                        if *keyed {
                            let key = row_store::equality_key(&row[..1])?.ok_or(catalog::Error::InvalidCatalog)?;
                            if !seen.insert(key) { continue }
                        }
                        args.truncate(parameters.len());
                        args.extend(row);
                        let (matched, changed) = execute(rest, access, &args, writer, eval, control, run)?;
                        totals.0 += matched;
                        totals.1 += changed;
                    }
                }
                Ok(())
            })?;
        }
        Input::Scan {
            source,
            rows,
            projection,
        } => {
            let images = executor::read_images(rows, &mut writer.direct(), source, parameters, eval, control)?;
            for row in images {
                project(writer, projection, row.values())?;
            }
        }
        Input::Values(projections) => {
            for plan in projections {
                project(writer, plan, &[])?;
            }
        }
    }
    Ok(totals)
}
