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

use error::transaction::Failure as TxFailure;
use std::io;

use values::ScalarValue;
use std::time::{Duration, Instant};

use engine::Isolation;
use executor::ExecContext;
use variables::{Key, Value as Setting};

use super::{Reply, Session};
use crate::rows::{Access, Writer};

/// Rule products have independent targets and triggers. Inherited children
/// belong to one command and share its statement triggers and row count.
struct Command {
    target: crate::CompiledWrite<crate::rows::BindingId>,
    children: Vec<crate::CompiledWrite<crate::rows::BindingId>>,
    can_set_tag: bool,
    output: Option<crate::write::Output>,
    uses_input: bool,
}

enum Product {
    Notify(query::Notification),
    Write(Command),
    Read(crate::write::ReadAction),
}

struct WriteInput {
    read: super::ReadPlan,
    keyed: bool,
}

impl WriteInput {
    fn for_each(
        &self,
        parameters: &[ScalarValue],
        access: &Access<'_>,
        control: ExecContext<'_>,
        eval: scalar::EvalContext<'_>,
        mut run: impl FnMut(&[ScalarValue]) -> error::Result<()>,
    ) -> error::Result<()> {
        let mut keys = crate::write::WriteKeys::new(self.keyed);
        self.read.execute(parameters, access, control, eval, |mut batches| {
            while let Some(batch) = batches.next_batch(std::num::NonZeroUsize::new(64).unwrap())? {
                for row in batch {
                    if keys.accept(&row)? { run(&row)? }
                }
            }
            Ok(())
        })
    }
}

pub(super) struct WritePlan {
    commands: Vec<Product>,
    source: Option<WriteInput>,
    kind: crate::WriteKind,
    input_types: Vec<Option<sql_types::SqlType>>,
}

impl WritePlan {
    pub(super) fn compile(
        access: &Access<'_>,
        write: crate::WriteSource<'_>,
        types: crate::catalog::Parameters<'_>,
    ) -> error::Result<Self> {
        let (node, returning) = write.node.split_returning();
        let write = crate::WriteSource { node, ..write };
        let joined = crate::write::joined_nodes(access.resolver()?, node)?;
        let query = match &joined {
            Some((_, query)) => query,
            None => match node.insert_select() {
                Some(select) => select,
                None => return Self::compile_commands(access, write, types, returning),
            },
        };
        let source = super::compile_read(access, crate::QuerySource {
            node: query, source: write.source, settings: write.settings,
        }, types)?;
        let columns = source.columns();
        let mut types = columns.iter().map(|column| Some(column.descriptor.sql_type.clone())).collect::<Vec<_>>();
        // A bare NULL acquires its target type on assignment. The standalone
        // SELECT descriptor would otherwise have already resolved it to text.
        if let Some(select) = query.as_query().filter(|q| q.set_query().is_none() && q.projections().len() == columns.len()) {
            for (ty, projection) in types.iter_mut().zip(select.projections()) {
                if projection.expression().literal().is_some_and(|v| v.kind == parser::LiteralKind::Null) {
                    *ty = None;
                }
            }
        }
        let keyed = joined.is_some();
        let node = match joined {
            Some((template, _)) => template,
            None => write.node.insert_parameter_row(columns.len()).ok_or_else(sql_error::unsupported)?,
        };
        // MERGE reuses INSERT assignments, but must never fire INSERT rules.
        // PostgreSQL rejects any non-SELECT rule on the MERGE target.
        if write.node.kind() == parser::NodeKind::Merge {
            let target = binding::write_target(&node).ok_or_else(sql_error::unsupported)?;
            let name = crate::rows::table_name((&target.source).into())?;
            let relation = access.resolver()?.relation(name)?
                .ok_or_else(|| crate::diagnostic::missing_relation(name.table))?;
            if relation.has_write_rules(access.replica())? {
                return Err(sql_error::Diagnostic::error(
                    sql_error::SqlState::FEATURE_NOT_SUPPORTED,
                    format!(r#"cannot execute MERGE on relation "{}""#, name.table),
                ).into());
            }
        }
        let mut plan = Self::compile_commands(access, crate::WriteSource { node: &node, ..write },
            crate::catalog::Parameters::Prepared(&types), returning)?;
        plan.source = Some(WriteInput { read: source, keyed });
        Ok(plan)
    }

    fn compile_commands(
        access: &Access<'_>,
        write: crate::WriteSource<'_>,
        types: crate::catalog::Parameters<'_>,
        returning: Option<&parser::Node>,
    ) -> error::Result<Self> {
        let target = binding::write_target(write.node).ok_or_else(sql_error::unsupported)?;
        let mut family = Vec::new();
        let recurse = !target.source.only && !matches!(target.kind, crate::WriteKind::Insert);
        let (mut statement, input_types) = crate::write::analyze_write(access.resolver()?, write, types, |name, kind| {
            access.write_target(name, kind, recurse.then_some(&mut family))
        })?;
        if let Some(node) = returning {
            if !family.is_empty() { return Err(sql_error::unsupported()); }
            let target = statement.target_mut().ok_or_else(sql_error::unsupported)?;
            target.data.bind_returning(access.resolver()?, node, write)?;
        }
        // Expansion can insert an original write ahead of its actions but
        // preserves the relative order of all auxiliary reads.
        let mut reads = std::collections::VecDeque::new();
        let products = crate::REWRITER.rewrite(
            statement,
            |_| Ok(()),
            |parent, write, condition, action| crate::write::fire_rule(access, parent, write, condition, action, &mut reads),
        )?;
        let mut commands = Vec::with_capacity(products.len());
        for product in products {
            let (mut product, bound) = match product.into_write() {
                Ok(parts) => parts,
                Err(query::BoundStatement::Notify(message)) => {
                    commands.push(Product::Notify(message));
                    continue;
                }
                Err(query::BoundStatement::Query(tree)) => {
                    let read = reads.pop_front().ok_or(catalog::Error::InvalidCatalog)?;
                    commands.push(Product::Read(read.plan(access, tree)?));
                    continue;
                }
                Err(_) => return Err(catalog::Error::InvalidCatalog.into()),
            };
            let uses_input = product.data.uses_input;
            let output = product.data.plan_returning(access.resolver()?)?;
            let root = crate::write::plan_write(access.resolver()?, *product.data, bound, product.exclusions)?;
            // Bind against each physical layout before writing anything. Child
            // columns need not share the parent's IDs, order, or primary key.
            let mut children = Vec::with_capacity(family.len());
            if !family.is_empty() {
                let parent = access.resolve(&root.table)?;
                for member in family.drain(..) {
                    let name = crate::TableReference {
                        schema: Some(member.schema_name.as_bytes()),
                        name: member.name.as_bytes(),
                    };
                    let mut table = access.inherited_write(name)?;
                    if table.handle.ok_or(catalog::Error::InvalidCatalog)?.version != member.version() {
                        return Err(engine::TransactionError::Outcome(TxFailure::StaleSchema).into());
                    }
                    table.catalog.schema = parent.schema_name.as_bytes().to_vec();
                    table.name = target.source.name.as_text().to_vec();
                    let plan = crate::prepare_write(access.resolver()?, write, types, |_, _| Ok(table))?;
                    children.push(plan);
                }
            }
            commands.push(Product::Write(Command { target: root, output, children, uses_input, can_set_tag: product.can_set_tag }));
        }
        let result = Self { commands, source: None, kind: target.kind, input_types };
        if returning.is_some() && result.output().is_none() {
            return Err(sql_error::Diagnostic::error(sql_error::SqlState::FEATURE_NOT_SUPPORTED,
                "cannot perform a write with RETURNING without a matching INSTEAD rule with RETURNING").into());
        }
        Ok(result)
    }

    pub(super) fn output(&self) -> Option<&crate::write::Output> {
        self.commands.iter().find_map(|p| match p {
            Product::Write(command) => command.output.as_ref(),
            Product::Read(_) | Product::Notify(_) => None,
        })
    }

    pub(super) fn parameter_types(&self, count: usize) -> Vec<Option<sql_types::SqlType>> {
        match &self.source {
            Some(source) => source.read.parameter_types(count),
            None if !self.input_types.is_empty() => self.input_types.clone(),
            None => self.commands.iter().find_map(|command| match command {
                Product::Write(command) => Some(command.target.parameter_types(count)),
                Product::Read(_) | Product::Notify(_) => None,
            }).unwrap_or_else(|| vec![None; count]),
        }
    }
}

impl Command {
    fn execute(
        &self,
        input: (Option<&WriteInput>, &[ScalarValue]),
        access: &Access<'_>,
        writer: &mut Writer<'_>,
        table: &catalog::Relation,
        eval: scalar::EvalContext<'_>,
        control: ExecContext<'_>,
    ) -> error::Result<u64> {
        let (source, parameters) = if self.uses_input { input } else { (None, &[][..]) };
        let Some(source) = source else {
            return self.target.execute_with_access(Some(access), self.output.as_ref(), writer, table, parameters, eval, control)
                .map(|counts| self.target.affected(counts));
        };
        let mut changed = 0;
        source.for_each(parameters, access, control, eval, |row| {
            let counts = self.target.execute_with_access(Some(access), self.output.as_ref(), writer, table, row, eval, control)?;
            changed += self.target.affected(counts);
            Ok(())
        })?;
        Ok(changed)
    }
}

#[derive(Clone, Copy)]
enum WriteTimeout {
    Transaction,
    Statement,
    Lock,
}

impl WriteTimeout {
    fn error(self) -> error::Error {
        match self {
            Self::Transaction => TxFailure::TimedOut.into(),
            Self::Statement => executor::ReadInterruption::TimedOut.into(),
            Self::Lock => TxFailure::Conflict.into(),
        }
    }
}

struct WriteDeadlines {
    transaction: Option<Instant>,
    statement: Option<Instant>,
    lock: Option<Instant>,
}

impl WriteDeadlines {
    fn earliest(&self) -> Option<(Instant, WriteTimeout)> {
        [
            (self.transaction, WriteTimeout::Transaction),
            (self.statement, WriteTimeout::Statement),
            (self.lock, WriteTimeout::Lock),
        ]
        .into_iter()
        .filter_map(|(deadline, reason)| deadline.map(|deadline| (deadline, reason)))
        .min_by_key(|(deadline, _)| *deadline)
    }
}

impl Session {
    pub(super) fn write(
        &mut self,
        write: crate::WriteSource<'_>,
        prepared: Option<(&super::PreparedMetadata, &[ScalarValue])>,
        emit: &mut impl FnMut(&[crate::SelectColumn], Vec<Vec<ScalarValue>>, super::ObjectNames<'_>) -> error::Result<()>,
    ) -> error::Result<Reply> {
        let implicit = self.autocommit() && self.active.is_none();
        let (reply, changes, output) = self.with_statement(implicit, |session, access, writer, control, pending| {
            session.execute_write(access, writer, control, pending, write, super::execution_parameters(prepared))
        })?;
        self.publish_settings(changes);
        if let Some((columns, rows)) = output {
            emit(&columns, rows, super::ObjectNames(None))?;
        }
        Ok(reply)
    }

    pub(super) fn block_write(
        &self,
        access: &Access<'_>,
        pending: &mut crate::rows::DeferredChecks,
        write: crate::WriteSource<'_>,
        params: (crate::catalog::Parameters<'_>, &[ScalarValue]),
    ) -> error::Result<()> {
        let txn = access.owner.ok_or_else(sql_error::invalid_row)?;
        let engine = self.instance.engine();
        let statement = engine.begin_statement(txn)?;
        let notice = |message| self.function_notice(message);
        let mut writer = Writer {
            details: Default::default(),
            date_style: sql_types::postgres::DateStyle::parse(self.date_style()),
            sequences: &self.sequences,
            notice: &notice,
            references: Default::default(),
            row_actions: Vec::new(),
            transitions: Vec::new(),
            rows: row_store::RowWriter::new(engine.statement_writes(txn, &statement)),
            engine,
            tx: txn,
            snapshot: &access.snapshot,
            resolver: access.resolver()?,
            authorized_functions: Default::default(),
        };
        let result = self.execute_write(access, &mut writer, ExecContext::default(), pending, write, params);
        engine.end_statement(txn, &statement, result.is_err())?;
        if result?.1.is_some() {
            return Err(sql_error::unsupported());
        }
        Ok(())
    }

    fn execute_write(
        &self,
        access: &Access<'_>,
        writer: &mut Writer<'_>,
        control: ExecContext<'_>,
        pending: &mut crate::rows::DeferredChecks,
        write: crate::WriteSource<'_>,
        (types, parameters): (crate::catalog::Parameters<'_>, &[ScalarValue]),
    ) -> error::Result<(Reply, Option<Box<variables::SessionSettings>>, Option<super::QueryRows>)> {
        let checks = std::cell::RefCell::new(crate::rows::DeferredChecks::default());
        let functions = super::functions::Calls::new(self, access).with_checks(&checks);
        let plan = WritePlan::compile(access, write, types);
        // Binding can wait on a DDL lock. Recheck the snapshot before running any functions.
        if ((self.autocommit() && self.active.is_none()) || writer.tx.isolation() == Isolation::ReadCommitted)
            && access.needs_rebind(&plan)?
        {
            return Err(TxFailure::StaleWrite.into());
        }
        let plan = plan?;
        let parameters = crate::relation_names::bind(access, types, parameters)?;
        if writer.tx.is_read_only() {
            return Err(TxFailure::ReadOnly.into());
        }
        let tag = match plan.kind {
            crate::WriteKind::Insert if write.node.kind() == parser::NodeKind::Merge => "MERGE",
            crate::WriteKind::Insert => "INSERT",
            crate::WriteKind::Delete => "DELETE",
            crate::WriteKind::Update => "UPDATE",
        };
        let catalog = self.instance.catalog()?;
        let mut changed = 0;
        for product in &plan.commands {
            let command = match product {
                Product::Write(command) => command,
                Product::Notify(message) => {
                    pending.channels.push(crate::notify::Operation::Notify(message.clone()));
                    continue;
                }
                Product::Read(read) => {
                    functions.evaluate(|eval| {
                        if read.uses_input {
                            if let Some(source) = &plan.source {
                                return source.for_each(&parameters, access, control, eval, |row| {
                                    read.run(access, writer, row, eval, control)
                                });
                            }
                        }
                        read.run(access, writer, if read.uses_input { &parameters } else { &[] }, eval, control)
                    })?;
                    continue;
                }
            };
            let table = access.resolve(&command.target.table)?;
            writer.details = command.target.details.clone();
            writer.transitions.clear();
            let event = match command.target.kind {
                crate::WriteKind::Insert => catalog::TriggerEvent::Insert,
                crate::WriteKind::Delete => catalog::TriggerEvent::Delete,
                crate::WriteKind::Update => catalog::TriggerEvent::Update,
            };
            let mut count = 0;
            for (index, target) in std::iter::once(&command.target).chain(&command.children).enumerate() {
                let child;
                let relation = if index == 0 {
                    &table
                } else {
                    child = access.resolve(&target.table)?;
                    &child
                };
                writer.row_actions.clear();
                writer.bind_transitions(&table, relation, event)?;
                writer.prepare_references(catalog, relation)?;
                self.prepare_row_actions(access, writer, relation, event)?;
                if index == 0 {
                    self.fire_triggers(writer, &table, event, true)?;
                }
                count += functions.evaluate(|eval| {
                    let result = if index == 0 {
                        command.execute((plan.source.as_ref(), &parameters), access, writer, relation, eval, control)
                    } else {
                        target.execute(writer, relation, &parameters, eval, control)
                            .map(|counts| target.affected(counts))
                    };
                    result.map_err(|error| crate::diagnostic::with_assignment_target(error, relation))
                })?;
                self.finish_writes(access, writer, pending)?;
            }
            self.fire_triggers(writer, &table, event, false)?;
            if command.can_set_tag {
                changed = count;
            }
        }
        let settings = functions.changes();
        pending.append(checks.into_inner());
        let output = plan.output().map(|out| (out.columns.clone(), out.rows.take()));
        Ok((Reply::Command(tag, Some(changed)), settings, output))
    }

    /// Drain referential actions breadth first. All effects belong to the
    /// caller's statement, but each target binds its own trigger programs.
    pub(super) fn finish_writes(
        &self,
        access: &Access<'_>,
        writer: &mut Writer<'_>,
        pending: &mut crate::rows::DeferredChecks,
    ) -> error::Result<()> {
        let catalog = self.instance.catalog()?;
        let mut work = writer.take_references();
        while let Some(action) = work.next_action() {
            let snapshot = writer.engine.catalog_snapshot(writer.tx)?;
            let event = action.event();
            let mut nested = writer.nested();
            let child = if let Some(event) = event {
                let child = catalog.resolver(&snapshot).with_search_path(access.path)
                    .cascade_target(action.child())?;
                nested.prepare_references(catalog, &child)?;
                nested.bind_transitions(&child, &child, event)?;
                self.prepare_row_actions(access, &mut nested, &child, event)?;
                self.fire_triggers(&nested, &child, event, true)?;
                child
            } else {
                catalog.key_relation(&snapshot, action.child())?
            };
            action.apply(&mut nested, catalog, &snapshot, &child)?;
            work.append(nested.take_references());
            if let Some(event) = event {
                self.fire_triggers(&nested, &child, event, false)?;
            }
        }
        work.validate(catalog, writer, pending)
    }

    pub(super) fn with_statement<T>(
        &mut self,
        implicit: bool,
        mut operation: impl FnMut(&Session, &Access<'_>, &mut Writer<'_>, ExecContext<'_>, &mut crate::rows::DeferredChecks) -> error::Result<T>,
    ) -> error::Result<T> {
        use engine::{transaction_failure, RowConflict};
        use error::transaction::Failure::{Deadlock, StaleSchema, StaleWrite, TimedOut};
        let started = Instant::now();
        let txn = match self.active.take() {
            Some(txn) => txn,
            None => self.begin_transaction(!implicit)?,
        };
        let instance = self.instance.clone();
        let engine = instance.engine();
        let mut deadlines = WriteDeadlines {
            transaction: txn.deadline(),
            statement: self
                .timeout(Key::QueryTimeout)
                .and_then(|timeout| started.checked_add(timeout)),
            lock: None,
        };
        let lock_timeout = self.timeout(Key::TransactionLockTimeout);
        let mut finish_failed = false;
        let result = (|| loop {
            let probe = self.cancellation_probe();
            let control = match self.check_write(&deadlines)? {
                Some((deadline, WriteTimeout::Transaction)) => {
                    ExecContext::transaction_deadline(deadline, None)
                }
                Some((deadline, _)) => ExecContext::new(deadline, None),
                None => ExecContext::default(),
            }.with_cancellation_probe(&probe);
            let statement = engine.begin_statement(&txn)?;
            let mut pending = crate::rows::DeferredChecks::default();
            let attempt = (|| {
                let snapshot = engine.statement_snapshot(&statement)?;
                let access = Access {
                    settings: Some((self.config.as_ref(), &self.settings)),
                    path: self.search_path(),
                    bindings: Default::default(),
                    reads: None,
                    owner: Some(&txn),
                    instance: &instance,
                    snapshot,
                };
                let notice = |message| self.function_notice(message);
                let mut writer = Writer {
                    details: Default::default(),
                    date_style: sql_types::postgres::DateStyle::parse(self.date_style()),
                    sequences: &self.sequences,
                    notice: &notice,
                    references: Default::default(),
                    row_actions: Vec::new(),
                    transitions: Vec::new(),
                    rows: row_store::RowWriter::new(engine.statement_writes(&txn, &statement)),
                    engine,
                    tx: &txn,
                    snapshot: &access.snapshot,
                    resolver: access.resolver()?,
                    authorized_functions: Default::default(),
                };
                let value = operation(self, &access, &mut writer, control, &mut pending)?;
                control.check()?;
                Ok::<_, error::Error>(value)
            })();
            if let Err(error) = engine.end_statement(&txn, &statement, attempt.is_err()) {
                finish_failed = true;
                return match attempt {
                    Err(ref error)
                        if matches!(transaction_failure(error), Some(Deadlock | TimedOut)) =>
                    {
                        attempt
                    }
                    _ if deadlines
                        .transaction
                        .is_some_and(|deadline| Instant::now() >= deadline) =>
                    {
                        Err(WriteTimeout::Transaction.error())
                    }
                    _ => Err(error.into()),
                };
            }
            drop(statement);
            if attempt.is_ok() {
                self.deferred.append(pending);
            }
            match attempt {
                Err(ref error) if error.is::<RowConflict>() => {
                    if let Some(RowConflict(Some(release))) = error.downcast_ref() {
                        if deadlines.lock.is_none() {
                            deadlines.lock =
                                lock_timeout.and_then(|limit| Instant::now().checked_add(limit));
                        }
                        // The watch owns no statement boundary. Wait with only the
                        // enclosing transaction and release it before the next attempt.
                        loop {
                            // The condition variable wakes on lock release. Only
                            // client disconnects and shutdown need periodic checks.
                            let check_client = Duration::from_millis(50);
                            let wait = self.check_write(&deadlines)?.map_or(
                                check_client,
                                |(deadline, _)| {
                                    deadline
                                        .saturating_duration_since(Instant::now())
                                        .min(check_client)
                                },
                            );
                            if release.wait(wait) {
                                break;
                            }
                        }
                    }
                }
                Err(ref error)
                    if transaction_failure(error) == Some(StaleWrite)
                        && (implicit || txn.isolation() == Isolation::ReadCommitted) => {}
                Err(ref error) if implicit && transaction_failure(error) == Some(StaleSchema) => {}
                Err(ref error)
                    if matches!(
                        error.downcast_ref::<executor::ReadInterruption>(),
                        Some(
                            executor::ReadInterruption::TimedOut
                                | executor::ReadInterruption::TransactionTimedOut
                        )
                    ) =>
                {
                    self.check_write(&deadlines)?;
                    return Err(executor::ReadInterruption::TimedOut.into());
                }
                result => return result,
            }
            if implicit {
                engine.refresh_retry_snapshot(&txn)?;
            }
        })();

        if implicit && result.is_ok() {
            let pending = std::mem::take(&mut self.deferred);
            if let Err(error) = pending.validate(&instance, &txn, self.search_path()) {
                let _ = engine.abort(&txn);
                return Err(error);
            }
            if let Err(error) = engine.commit(&txn) {
                let _ = engine.abort(&txn);
                return Err(error.into());
            }
            self.publish_channels(pending.channels);
        } else if implicit
            || finish_failed
            || result.as_ref().is_err_and(|error| {
                error.is::<crate::OutputError>()
                    || matches!(
                        transaction_failure(error),
                        Some(
                            Deadlock
                                | StaleWrite
                                | StaleSchema
                                | TimedOut
                                | TxFailure::RollbackRequired
                        )
                    )
            })
        {
            if let Err(error) = engine.abort(&txn) {
                if !implicit {
                    self.active = Some(txn);
                }
                return Err(error.into());
            }
            if !implicit {
                self.settings.finish(false);
            }
        } else {
            self.active = Some(txn);
        }
        result
    }

    pub(super) fn timeout(&self, key: Key) -> Option<Duration> {
        let pg_key = match key {
            Key::QueryTimeout => Some(Key::StatementTimeout),
            Key::TransactionLockTimeout => Some(Key::LockTimeout),
            _ => None,
        };
        // Preserve explicitly selected legacy limits. A fresh PG session has
        // no implicit statement or lock deadline when its settings show zero.
        if let Some(pg_key) = pg_key.filter(|pg| self.settings.configured(*pg) || !self.settings.configured(key)) {
            let Some(Setting::Integer(ms)) = self.settings.get(pg_key) else { unreachable!() };
            return (*ms != 0).then(|| Duration::from_millis(*ms));
        }
        let setting = self.settings.get(key)?;
        let micros = match setting {
            Setting::Integer(value) => *value,
            Setting::Signed(value) => u64::try_from(*value).ok()?,
            _ => return None,
        };
        Some(Duration::from_micros(micros))
    }

    fn check_write(
        &self,
        deadlines: &WriteDeadlines,
    ) -> error::Result<Option<(Instant, WriteTimeout)>> {
        if (self.disconnected)() {
            return Err(crate::OutputError(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "connection closed during write",
            ))
            .into());
        }
        let earliest = deadlines.earliest();
        if let Some((deadline, reason)) = earliest {
            if Instant::now() >= deadline {
                return Err(reason.error());
            }
        }
        Ok(earliest)
    }
}
