// Copyright (c) 2026 OceanBase.
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "sirius_owner_api.h"

namespace oceanbase {
namespace common {
class ObIAllocator;
class ObObj;
}
namespace sql {
class ObLogPlan;

// The allocator belongs to the cached physical plan. Parameters stay as
// ordinals until a specific execution binds its values.
const SiriusPlanRelation *export_sirius_plan(ObLogPlan &plan, common::ObIAllocator &allocator);
SiriusPlanValue sirius_plan_value(const common::ObObj &value, common::ObIAllocator &allocator);
} // namespace sql
} // namespace oceanbase
