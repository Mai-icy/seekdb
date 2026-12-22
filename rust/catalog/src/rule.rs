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

//! DML rules persist bound statements. Resolve names, defaults and grants
//! on the statement snapshot, independently of the current search path.
use super::*;
use query::codec::{rule::Definition, References};
use sql_types::postgres::RuleEvent;

pub struct RuleDefinition<'sql, T> {
    pub event: RuleEvent,
    pub instead: bool,
    pub owner: Oid,
    pub targets: Vec<T>,
    pub body: Definition<'sql>,
}

pub struct WriteRule {
    pub instead: bool,
    pub condition: Option<query::Expr>,
    pub actions: Vec<RuleAction>,
}

pub enum RuleAction {
    Notify(query::Notification),
    Query { owner: Oid, tree: Box<query::Query<'static>> },
    Write(WriteAction),
}

pub struct WriteAction {
    pub owner: Oid,
    pub target: Oid,
    pub only: bool,
    pub overriding: Option<query::codec::rule::Overriding>,
    pub returning: Vec<query::Expr>,
    pub schema: String,
    pub name: String,
    pub statement: query::BoundStatement<'static>,
}

pub(crate) fn dependencies(rule: &Rewrite, refs: &References) -> Result<Vec<DependencyEdge>> {
    let dependent = ObjectAddress::rule(rule.oid);
    let mut edges = DependencyEdge::references(dependent, refs, None)?;
    edges.push(DependencyEdge {
        dependent,
        referenced: ObjectAddress::relation(rule.ev_class),
        kind: DependencyKind::Auto,
    });
    Ok(edges)
}

impl Rewrite {
    pub(crate) fn fires(&self, replica: bool) -> bool {
        match self.ev_enabled.as_str() {
            "A" => true,
            "O" => !replica,
            "R" => replica,
            _ => false,
        }
    }
}

impl Reader<'_> {
    pub(crate) fn rule_definition(self, rule: &Rewrite) -> Result<(Definition<'static>, References)> {
        if !matches!(rule.ev_enabled.as_str(), "O" | "D" | "A" | "R") {
            return Err(Error::InvalidCatalog);
        }
        let event = match rule.ev_type.as_str() {
            "2" => RuleEvent::Update,
            "3" => RuleEvent::Insert,
            "4" => RuleEvent::Delete,
            _ => return Err(Error::InvalidCatalog),
        };
        Definition::decode(rule.ev_class, event, &rule.ev_qual, &rule.ev_action, &self.resolver())
            .map_err(|_| Error::InvalidCatalog)
    }

    pub(crate) fn write_rule(self, rule: &Rewrite, owner: &Class) -> Result<WriteRule> {
        let (def, _) = self.rule_definition(rule)?;
        let actions = def
            .actions
            .into_iter()
            .map(|action| {
                let (options, statement) = match action.into_write() {
                    Ok(parts) => parts,
                    Err(query::BoundStatement::Query(tree)) => return Ok(RuleAction::Query { owner: owner.relowner, tree }),
                    Err(query::BoundStatement::Notify(message)) => return Ok(RuleAction::Notify(message)),
                    Err(_) => return Err(Error::InvalidCatalog),
                };
                let target = self.require::<Class>(options.oid)?;
                if !matches!(target.relkind.as_str(), "r" | "p" | "v") {
                    return Err(Error::InvalidCatalog);
                }
                Ok(RuleAction::Write(WriteAction {
                    owner: owner.relowner,
                    target: target.oid,
                    only: options.only,
                    overriding: options.overriding,
                    returning: options.returning,
                    schema: self.require::<Namespace>(target.relnamespace)?.nspname,
                    name: target.relname,
                    statement,
                }))
            })
            .collect::<Result<_>>()?;
        Ok(WriteRule {
            instead: rule.is_instead != 0,
            condition: def.condition,
            actions,
        })
    }

    pub(crate) fn view_default(self, field: &Attribute) -> Result<Option<query::Expr>> {
        if field.atthasdef == 0 {
            return Ok(None);
        }
        let d = self
            .lookup::<DefaultExpr>(Oid(2656), &pair(field.attrelid, field.attnum))?
            .ok_or(Error::InvalidCatalog)?;
        query::codec::decode_default(d.adbin.as_bytes(), &self.resolver())
            .map(Some)
            .map_err(|_| Error::InvalidCatalog)
    }
}
