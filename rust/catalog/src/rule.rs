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

//! Rule references use relation OIDs and attribute numbers so renames do
//! not retarget either side of a NEW projection.
use super::*;
use sql_types::postgres::RuleEvent;

pub struct RuleDefinition<T> {
    pub event: RuleEvent,
    pub instead: bool,
    /// No target means DO NOTHING. An empty field list denotes NEW.*.
    pub target: Option<T>,
    pub fields: Vec<String>,
    pub columns: Vec<String>,
}

pub struct WriteRule {
    pub instead: bool,
    pub action: Option<InsertProjection>,
}

pub struct InsertProjection {
    pub owner: Oid,
    pub view: Option<Oid>,
    pub target: Oid,
    pub schema: String,
    pub name: String,
    pub columns: Vec<InsertField>,
}

pub struct InsertField {
    pub source_id: u64,
    pub target_id: u64,
    pub default: Option<query::Expr>,
}

pub(crate) enum Action {
    Nothing,
    Insert { target: Oid, columns: Vec<(i64, i64)> },
}

impl Action {
    pub(crate) fn encode(&self) -> String {
        let Self::Insert { target, columns } = self else { return "NOTHING".into() };
        let mut action = format!("INSERT {} NEW", target.0);
        for (source, dest) in columns {
            action.push_str(&format!(" {source}:{dest}"));
        }
        action
    }

    pub(crate) fn decode(rule: &Rewrite) -> Result<Self> {
        if rule.ev_qual != "<>" || rule.ev_enabled != "O"
            || !matches!(rule.ev_type.as_str(), "2" | "3" | "4")
        {
            return Err(Error::InvalidCatalog);
        }
        if rule.ev_action == "NOTHING" {
            return Ok(Self::Nothing);
        }
        let mut words = rule.ev_action.split_ascii_whitespace();
        if words.next() != Some("INSERT") || rule.ev_type == "4" {
            return Err(Error::InvalidCatalog);
        }
        let target = Oid(words.next().and_then(|s| s.parse().ok()).ok_or(Error::InvalidCatalog)?);
        if words.next() != Some("NEW") {
            return Err(Error::InvalidCatalog);
        }
        let mut columns = Vec::new();
        let mut targets = std::collections::BTreeSet::new();
        for word in words {
            let (source, dest) = word.split_once(':').ok_or(Error::InvalidCatalog)?;
            let number = |s: &str| s.parse::<i64>().ok().filter(|n| (1..=32767).contains(n)).ok_or(Error::InvalidCatalog);
            let dest = number(dest)?;
            if !targets.insert(dest) {
                return Err(Error::InvalidCatalog);
            }
            columns.push((number(source)?, dest));
        }
        if columns.is_empty() {
            return Err(Error::InvalidCatalog);
        }
        Ok(Self::Insert { target, columns })
    }

    pub(crate) fn dependencies(&self, rule: &Rewrite) -> Result<Vec<DependencyEdge>> {
        let dependent = ObjectAddress::rule(rule.oid);
        let mut deps = vec![DependencyEdge {
            dependent,
            referenced: ObjectAddress::relation(rule.ev_class),
            kind: DependencyKind::Auto,
        }];
        if let Self::Insert { target, columns } = self {
            for &(source, dest) in columns {
                for (oid, num) in [(rule.ev_class, source), (*target, dest)] {
                    deps.push(DependencyEdge {
                        dependent,
                        referenced: ObjectAddress::column(oid, num)?,
                        kind: DependencyKind::Normal,
                    });
                }
            }
            deps.sort_unstable();
            deps.dedup();
        }
        Ok(deps)
    }

    pub(crate) fn project(&self, read: Reader<'_>, owner: &Class) -> Result<Option<InsertProjection>> {
        let Self::Insert { target, columns: mapping } = self else { return Ok(None) };
        let target = read.require::<Class>(*target)?;
        let schema = read.require::<Namespace>(target.relnamespace)?.nspname;
        if !matches!(target.relkind.as_str(), "r" | "p") {
            return Err(Error::InvalidCatalog);
        }
        let mut columns = Vec::with_capacity(mapping.len());
        for &(source, number) in mapping {
            let field = read.require::<Attribute>((i64::from(owner.oid) << 16) | source)?;
            let dest = read.require::<Attribute>((i64::from(target.oid) << 16) | number)?;
            if field.attisdropped != 0 || dest.attisdropped != 0
                || dest.atttypid != field.atttypid || dest.atttypmod != field.atttypmod
                || !field.attgenerated.is_empty() || !field.attidentity.is_empty()
                || !dest.attgenerated.is_empty() || !dest.attidentity.is_empty()
            {
                return Err(Error::InvalidCatalog);
            }
            columns.push(InsertField {
                source_id: if owner.relkind == "v" { source.try_into()? } else { field._id.try_into()? },
                target_id: dest._id.try_into()?,
                default: read.view_default(&field)?,
            });
        }
        Ok(Some(InsertProjection {
            owner: owner.relowner,
            view: (owner.relkind == "v").then_some(owner.oid),
            target: target.oid,
            schema,
            name: target.relname,
            columns,
        }))
    }
}

impl Reader<'_> {
    pub(crate) fn view_default(self, field: &Attribute) -> Result<Option<query::Expr>> {
        if field.atthasdef == 0 {
            return Ok(None);
        }
        let d = self.lookup::<DefaultExpr>(Oid(2656), &pair(field.attrelid, field.attnum))?
            .ok_or(Error::InvalidCatalog)?;
        query::codec::decode_default(d.adbin.as_bytes(), &self.resolver())
            .map(Some).map_err(|_| Error::InvalidCatalog)
    }
}
