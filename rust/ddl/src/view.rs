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

//! Views have no storage roots to allocate or retire.
use super::{Ddl, DropBehavior};
use catalog::TableName;

impl<S: catalog_storage::SchemaChange> Ddl<'_, S> {
    pub fn create_view(
        &self,
        name: TableName<'_>,
        query: query::Query<'_>,
        replace: bool,
        options: &[catalog::RelationOption<'_>],
    ) -> error::Result<()> {
        self.execute(|catalog| {
            let change = catalog.stage_create_view(name, query, replace, options)?;
            self.rebuild_record_indexes(self.project_records(&catalog, change)?)
        })
    }

    pub fn alter_view(
        &self,
        name: TableName<'_>,
        change: catalog::ViewChange<'_>,
    ) -> error::Result<()> {
        self.execute(|catalog| Ok(catalog.stage_alter_view(name, change)?))
    }

    pub fn replace_select_rule(&self, name: TableName<'_>, owner: catalog::Oid, query: query::Query<'_>) -> error::Result<()> {
        self.execute(|catalog| Ok(catalog.replace_select_rule(name, owner, query)?))
    }

    pub fn create_rule(
        &self,
        relation: TableName<'_>,
        rule: &str,
        definition: catalog::RuleDefinition<TableName<'_>>,
        replace: bool,
    ) -> error::Result<()> {
        self.execute(|catalog| Ok(catalog.stage_rule(relation, rule, definition, replace)?))
    }

    pub fn rename_rule(&self, relation: TableName<'_>, rule: &str, new: &str) -> error::Result<()> {
        self.execute(|catalog| Ok(catalog.rename_rule(relation, rule, new)?))
    }

    pub fn set_rule_mode(&self, relation: TableName<'_>, rule: &str, mode: sql_types::postgres::RuleMode) -> error::Result<()> {
        self.execute(|catalog| Ok(catalog.set_rule_mode(relation, rule, mode)?))
    }

    pub fn drop_rule(&self, relation: TableName<'_>, rule: &str, behavior: DropBehavior) -> error::Result<()> {
        self.execute(|catalog| Ok(catalog.drop_rule(relation, rule, behavior)?))
    }

    pub fn drop_views(
        &self,
        names: Vec<TableName<'_>>,
        if_exists: bool,
        behavior: DropBehavior,
        path: catalog::SearchPath<'_>,
    ) -> error::Result<Vec<String>> {
        self.drop_relations(names, if_exists, behavior, path, |catalog, name| {
            catalog.lock_view_for_drop(name)
        })
    }
}
