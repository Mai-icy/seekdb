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

use super::{Expr, Predicate};
use ::sql_types::SqlType;

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub enum AssignmentValue {
    Default,
    Scalar(Expr),
    /// Ordered subscript/value pairs for one target. Preserving the rest
    /// of the array is part of the write, not a user SELECT reference.
    ArrayElements(Vec<[Expr; 2]>),
}

impl AssignmentValue {
    pub fn expressions(&self) -> &[Expr] {
        match self {
            Self::Default => &[],
            Self::Scalar(expr) => std::slice::from_ref(expr),
            Self::ArrayElements(changes) => changes.as_flattened(),
        }
    }

    pub fn expressions_mut(&mut self) -> &mut [Expr] {
        match self {
            Self::Default => &mut [],
            Self::Scalar(expr) => std::slice::from_mut(expr),
            Self::ArrayElements(changes) => changes.as_flattened_mut(),
        }
    }
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct Assignment {
    pub column: super::CatalogColumnId,
    pub target_type: SqlType,
    pub value: AssignmentValue,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum WriteKind {
    Insert,
    Update,
    Delete,
}

#[derive(Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct Notification {
    pub channel: String,
    pub payload: String,
}

impl Notification {
    pub fn valid(&self) -> bool {
        !self.channel.is_empty() && !self.channel.contains('\0') && !self.payload.contains('\0') && self.payload.len() < 8000
    }
}

/// A resolved statement. Binding diagnostics never cross this boundary.
/// The target is supplied by the caller: a catalog OID in a stored action,
/// or the resolved target and its execution context during rewriting.
#[derive(serde::Serialize, serde::Deserialize)]
pub enum BoundStatement<'sql, T = ()> {
    Query(Box<super::Query<'sql>>),
    Notify(Notification),
    Insert {
        target: T,
        /// A query source supplies one output tuple to the assignment template.
        source: Option<Box<super::Query<'sql>>>,
        rows: Vec<Vec<Assignment>>,
        /// Explicit primary key for ON CONFLICT (key) DO NOTHING.
        conflict_key: Option<super::CatalogColumnId>,
    },
    Update { target: T, source: Option<Box<super::Query<'sql>>>, filter: Vec<Predicate>, assignments: Vec<Assignment> },
    Delete { target: T, source: Option<Box<super::Query<'sql>>>, filter: Vec<Predicate> },
}

impl<'sql, T> BoundStatement<'sql, T> {
    pub fn write_kind(&self) -> Option<WriteKind> {
        match self {
            Self::Query(_) | Self::Notify(_) => None,
            Self::Insert { .. } => Some(WriteKind::Insert),
            Self::Update { .. } => Some(WriteKind::Update),
            Self::Delete { .. } => Some(WriteKind::Delete),
        }
    }

    pub fn target(&self) -> Option<&T> {
        match self {
            Self::Query(_) | Self::Notify(_) => None,
            Self::Insert { target, .. } | Self::Update { target, .. } | Self::Delete { target, .. } => Some(target),
        }
    }

    pub fn target_mut(&mut self) -> Option<&mut T> {
        match self {
            Self::Query(_) | Self::Notify(_) => None,
            Self::Insert { target, .. } | Self::Update { target, .. } | Self::Delete { target, .. } => Some(target),
        }
    }

    pub fn source_mut(&mut self) -> Option<&mut Option<Box<super::Query<'sql>>>> {
        match self {
            Self::Insert { source, .. } | Self::Update { source, .. } | Self::Delete { source, .. } => Some(source),
            Self::Query(_) | Self::Notify(_) => None,
        }
    }

    /// Detach planning metadata without cloning the assignments or conditions.
    pub fn into_write(self) -> Result<(T, BoundStatement<'sql>), Self> {
        Ok(match self {
            Self::Query(_) | Self::Notify(_) => return Err(self),
            Self::Insert { target, source, rows, conflict_key } => (target, BoundStatement::Insert { target: (), source, rows, conflict_key }),
            Self::Update { target, source, filter, assignments } => {
                (target, BoundStatement::Update { target: (), source, filter, assignments })
            }
            Self::Delete { target, source, filter } => (target, BoundStatement::Delete { target: (), source, filter }),
        })
    }
}

impl<'sql> BoundStatement<'sql> {
    pub fn with_target<T>(self, target: T) -> BoundStatement<'sql, T> {
        match self {
            Self::Query(query) => BoundStatement::Query(query),
            Self::Notify(message) => BoundStatement::Notify(message),
            Self::Insert { source, rows, conflict_key, .. } => BoundStatement::Insert { target, source, rows, conflict_key },
            Self::Update { source, filter, assignments, .. } => BoundStatement::Update { target, source, filter, assignments },
            Self::Delete { source, filter, .. } => BoundStatement::Delete { target, source, filter },
        }
    }
}
