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

//! Select access paths and construct executable SQL plans.

mod access;
mod lower;
mod query;

pub use access::key_comparison;
pub use lower::{ColumnDefault, LoweredQuery, LoweredWrite, LoweringError, WriteColumn};
pub use query::{generate, ColumnOrigin, ColumnOrigins, PlanCatalog, ScanTable};

use ::query::{BoundStatement, Predicate};
use executor::plan::{write::WriteRows, PrimaryKeySelection};

/// Compile a bound schema expression against the actual physical column order.
pub fn row_expression(
    expr: &::query::Expr,
    columns: &[u64],
) -> Result<std::sync::Arc<scalar::PhysicalExpr>, LoweringError> {
    lower::Lowering::new(columns).expression(expr)
}

/// Use the same destination assignment as INSERT and UPDATE during a rewrite.
pub fn row_assignment(
    expr: &::query::Expr,
    columns: &[u64],
    target: sql_types::SqlType,
) -> Result<std::sync::Arc<scalar::PhysicalExpr>, LoweringError> {
    lower::Lowering::new(columns).assignment(expr, target)
}

pub fn plan_write(write: BoundStatement, columns: &[WriteColumn]) -> Result<LoweredWrite, LoweringError> {
    let selection = match &write {
        BoundStatement::Query(_) | BoundStatement::Notify(_) => return Err(LoweringError::Unsupported),
        BoundStatement::Insert { .. } => PrimaryKeySelection::Full,
        BoundStatement::Update { filter, .. } | BoundStatement::Delete { filter, .. } => {
            let primary = columns.iter().find(|column| column.primary).map(|column| column.id);
            write_selection(filter, primary)
        }
    };
    lower::generate_write(write, columns, selection)
}

fn write_selection(filter: &[Predicate], primary: Option<u64>) -> PrimaryKeySelection {
    access::primary_access(&access::search_keys(filter), primary)
}

/// Scan the same event rows as a write, without generating its assignments.
pub fn plan_write_scan(
    filter: &[Predicate],
    columns: &[u64],
    primary: Option<u64>,
) -> Result<WriteRows, LoweringError> {
    lower::generate_write_scan(filter, columns, write_selection(filter, primary))
}
