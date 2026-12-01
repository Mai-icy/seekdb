/*
 * Copyright (c) 2026 OceanBase.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#pragma once

#include "common/object/ob_object.h"

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

namespace oceanbase::sql {
class ObLogPlan;

// The plan allocator owns the template and the scan metadata. No execution
// parameter, transaction state or reader is retained by the cached plan.
struct SubstraitPlan {
  const char *data;
  size_t size;
  uint64_t table_id;
  int64_t table_schema_version;
  const uint64_t *column_ids;
  size_t column_count;
  bool has_parameters;
};

// named_input overrides the catalog table name for a query-local data source.
const SubstraitPlan *export_substrait_plan(ObLogPlan &plan, common::ObIAllocator &allocator,
                                          std::string_view named_input = {});
std::string bind_substrait_plan(const SubstraitPlan &plan, const common::ParamStore &parameters);
} // namespace oceanbase::sql
