// Copyright (c) 2026 OceanBase.
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "sql/executor/ob_execute_result.h"
#include "sql/engine/sirius/sirius_owner_api.h"
#include "lib/allocator/page_arena.h"
#include <vector>

namespace oceanbase {
namespace transaction { class ObTxReadSnapshot; }
namespace sql {
class ObResultSet;
// Only set while this SQL worker reads inputs through nested SQL. This preserves
// the outer statement snapshot even at READ COMMITTED isolation.
const transaction::ObTxReadSnapshot *sirius_input_snapshot();

class SiriusQueryResult : public ObIExecuteResult {
public:
  static int create_if_requested(ObResultSet &result, SiriusQueryResult *&out);
  explicit SiriusQueryResult(ObResultSet &result, common::ObIAllocator &allocator)
      : result_(result), cells_allocator_(allocator) {}
  ~SiriusQueryResult() override;
  int open(ObExecContext &ctx) override;
  int get_next_row(ObExecContext &ctx, const common::ObNewRow *&row) override;
  int close(ObExecContext &ctx) override;
private:
  void release_result();
  ObResultSet &result_;
  const SiriusOwnerApi *api_ = nullptr;
  SiriusOwnerResult *handle_ = nullptr;
  common::ObArenaAllocator cells_allocator_;
  std::vector<SiriusOwnerCell> cells_;
  bool opened_ = false;
  common::ObNewRow row_;
};
} }
