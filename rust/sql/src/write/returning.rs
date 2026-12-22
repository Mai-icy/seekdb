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


//! RETURNING reads the normalized row of the command that owns the result.
//! An INSTEAD action supplies expressions in the original relation's order.
use super::WriteTable;
use crate::SelectColumn;
use catalog_types::{ColumnVisibility, Table};
use query::{BoundStatement, Expr};
use std::{cell::RefCell, collections::BTreeSet, sync::Arc};
use values::ScalarValue;

pub(crate) struct Returning {
    pub expressions: Vec<Expr>,
    columns: Vec<SelectColumn>,
}

pub(crate) struct Output {
    pub columns: Vec<SelectColumn>,
    programs: Vec<Arc<scalar::PhysicalExpr>>,
    pub rows: RefCell<Vec<Vec<ScalarValue>>>,
}

impl Output {
    pub fn capture(&self, row: &[ScalarValue], parameters: &[ScalarValue], eval: scalar::EvalContext<'_>) -> error::Result<()> {
        let values = self.programs.iter()
            .map(|program| program.evaluate_with_values(row, parameters, eval))
            .collect::<Result<Vec<_>, _>>()?;
        self.rows.borrow_mut().push(values);
        Ok(())
    }
}

impl Returning {
    pub fn bind(
        resolver: catalog::Resolver<'_, '_>,
        table: &Table,
        name: &[u8],
        node: &parser::Node,
        sql: &[u8],
        settings: crate::CompileSettings,
        scope: Option<&binding::DmlRuleScope>,
    ) -> error::Result<Self> {
        let snapshot = super::write_snapshot(resolver, crate::catalog::Parameters::Simple, table, name);
        let mut context = settings.binding(&table.schema, false);
        if let Some(scope) = scope { context = scope.context(context) }
        let Some(BoundStatement::Query(tree)) = binding::bind_native_read(node, sql, context, &snapshot)? else {
            return Err(sql_error::unsupported());
        };
        if !tree.subqueries.is_empty() || tree.relations.len() != 1 || tree.grouping.is_some() {
            return Err(sql_error::unsupported());
        }
        let mut expressions = Vec::new();
        let mut columns = Vec::new();
        for item in tree.projection {
            let expr = item.expression;
            let descriptor = sql_types::ColumnDesc::new(item.sql_type.ok_or_else(sql_error::unsupported)?, expr.nullable());
            columns.push(SelectColumn {
                procedure_labels: None,
                descriptor,
                display_length: None,
                computed: !matches!(expr, Expr::Column(_)),
                primary_key: false,
                schema: table.schema.clone(),
                table: name.to_vec(),
                original_table: name.to_vec(),
                name: item.display_name.into_owned(),
                original_name: item.original_name.map(|name| name.into_owned()).unwrap_or_default(),
            });
            expressions.push(expr);
        }
        Ok(Self { expressions, columns })
    }

    pub fn validate_shape(&self, table: &Table) -> error::Result<()> {
        let expected = table.columns.iter().filter(|c| c.visibility == ColumnVisibility::Visible)
            .map(|c| &c.column_type.sql_type);
        if !expected.eq(self.columns.iter().map(|c| &c.descriptor.sql_type)) {
            return Err(sql_error::Diagnostic::error(sql_error::SqlState::INVALID_OBJECT_DEFINITION,
                "RETURNING list does not match the rule's event relation").into());
        }
        Ok(())
    }

    pub fn check(&self, table: &WriteTable<impl Sized>) -> error::Result<()> {
        if let Some(access) = &table.access {
            let mut reads = BTreeSet::new();
            for expr in &self.expressions {
                expr.read_columns(&mut reads);
            }
            for id in reads {
                access.require_select(Some(id))?;
            }
        }
        Ok(())
    }

    pub fn replace<T>(&self, parent: &WriteTable<T>, outputs: &[Expr]) -> error::Result<Self> {
        let input = parent.views.last().map_or(&parent.catalog, |v| &v.metadata);
        let mut result = Self { columns: self.columns.clone(), expressions: self.expressions.clone() };
        result.substitute(|id| {
            let slot = input.columns.iter().filter(|c| c.visibility == ColumnVisibility::Visible)
                .position(|c| c.id == id)?;
            outputs.get(slot).cloned()
        })?;
        Ok(result)
    }

    fn substitute(&mut self, mut lookup: impl FnMut(u64) -> Option<Expr>) -> error::Result<()> {
        let mut invalid = false;
        for expr in &mut self.expressions {
            expr.substitute_columns(&mut |var, _| {
                let replacement = var.catalog_id().and_then(|id| lookup(id.0));
                invalid |= replacement.is_none();
                replacement
            });
        }
        if invalid { return Err(sql_error::unsupported()); }
        Ok(())
    }

    pub fn plan<T>(mut self, table: &WriteTable<T>, resolver: catalog::Resolver<'_, '_>) -> error::Result<Output> {
        self.check(table)?;
        for view in table.views.iter().rev() {
            self.substitute(|id| view.mapping.columns.get(id.checked_sub(1)? as usize).map(|c| c.expression.clone()))?;
        }
        let ids = table.columns.iter().map(|c| c.id).collect::<Vec<_>>();
        let mut programs = Vec::new();
        for mut expr in self.expressions {
            table.virtuals.expand_row(&mut expr);
            for oid in expr.called_functions() {
                resolver.require_execute(oid)?;
            }
            programs.push(codegen::row_expression(&expr, &ids)?);
        }
        Ok(Output { columns: self.columns, programs, rows: RefCell::default() })
    }
}

impl<T> super::WriteTarget<T> {
    pub(crate) fn bind_returning(&mut self, resolver: catalog::Resolver<'_, '_>, node: &parser::Node, write: crate::WriteSource<'_>) -> error::Result<()> {
        let input = self.table.views.last().map_or(&self.table.catalog, |v| &v.metadata);
        let ret = Returning::bind(resolver, input, &self.table.name, node, write.source, write.settings, None)?;
        ret.check(&self.table)?;
        self.returning = Some(ret);
        Ok(())
    }

    pub(crate) fn plan_returning(&mut self, resolver: catalog::Resolver<'_, '_>) -> error::Result<Option<Output>> {
        self.returning.take().map(|r| r.plan(&self.table, resolver)).transpose()
    }
}
