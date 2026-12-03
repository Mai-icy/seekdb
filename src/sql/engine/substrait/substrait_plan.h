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

inline constexpr size_t max_substrait_scans = 64;

struct SubstraitScan {
  uint64_t table_id;
  int64_t table_schema_version;
  const uint64_t *column_ids;
  size_t column_count;
  bool has_snapshot_query;
};

// The plan allocator owns the template and the scan metadata. No execution
// parameter, transaction state or reader is retained by the cached plan.
struct SubstraitPlan {
  const char *data;
  size_t size;
  const SubstraitScan *scans;
  size_t scan_count;
  bool needs_binding;
};

// With a prefix, each read names its input using the scan's zero-based index.
const SubstraitPlan *export_substrait_plan(ObLogPlan &plan, common::ObIAllocator &allocator,
                                          std::string_view input_prefix = {});
std::string bind_substrait_plan(const SubstraitPlan &plan, const common::ParamStore &parameters);
} // namespace oceanbase::sql
