// Copyright (c) 2026 OceanBase.
// SPDX-License-Identifier: Apache-2.0
#define USING_LOG_PREFIX SQL_ENG
#include "sirius_query_result.h"
#include "sql/engine/substrait/substrait_plan.h"
#include "sirius_binary_column.h"
#include "arrow_scan_reader.h"
#include "sirius_owner_api.h"
#include "common/timezone/ob_time_convert.h"
#include "sql/ob_result_set.h"
#include "sql/ob_sql_context.h"
#include "sql/engine/ob_physical_plan.h"
#include "sql/session/ob_sql_session_info.h"
#include "sql/session/ob_inner_sql_connection.h"
#include "query/session/ob_inner_sql_connection_access.h"
#include "query/engine/basic/ob_row_to_expr_projector.h"
#include "data_plane/access/ob_table_param.h"
#include "data_plane/access/ob_table_scan_param.h"
#include "data_plane/transaction/ob_i_transaction_service.h"
#include "sql/resolver/cmd/ob_call_procedure_stmt.h"
#include "rust/config.h"
#include "share/rc/ob_server_runtime.h"
#include "share/schema/ob_schema_getter_guard.h"
#include "share/schema/ob_table_schema.h"
#include "share/object/ob_obj_cast.h"
#include "common/mysqlclient/ob_mysql_result.h"
#include "lib/string/ob_sql_string.h"
#include <algorithm>
#include <array>
#include <charconv>
#include <type_traits>
#include <vector>
#include <cstring>
#include <memory>
#include <cstdlib>
#if defined(__linux__)
#include <dlfcn.h>
#endif
#include <limits>
#include <stdexcept>
#include <utility>

namespace oceanbase { namespace sql {
using namespace common;
using namespace share;
using namespace share::schema;
namespace {
thread_local const transaction::ObTxReadSnapshot *input_snapshot = nullptr;
std::string text(const ObString &s) { return std::string(s.ptr(), s.length()); }
bool identifier(const std::string &s) {
  return !s.empty() && s.size() <= 64 && s[0] >= 'a' && s[0] <= 'z'
      && s.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_") == std::string::npos;
}
std::string format(const ObColumnSchemaV2 &column) {
  switch (column.get_data_type()) {
    case ObTinyIntType: return "c";
    case ObSmallIntType: return "s";
    case ObMediumIntType: case ObInt32Type: return "i";
    case ObIntType: return "l";
    case ObFloatType: return "f";
    case ObDoubleType: return "g";
    case ObDateType: case ObMySQLDateType: return "tdD";
    case ObCharType: case ObVarcharType:
      // Arrow UTF-8 strings cannot represent arbitrary bytes from the binary
      // character set. Keep bytewise comparison semantics without claiming
      // support for values that fail Arrow's UTF-8 validation.
      if (column.get_collation_type() != CS_TYPE_UTF8MB4_BIN)
        throw std::runtime_error("Sirius adapter requires utf8mb4_bin text columns");
      return "u";
    case ObNumberType: case ObDecimalIntType: {
      const auto precision = column.get_accuracy().get_precision();
      const auto scale = column.get_accuracy().get_scale();
      if (precision >= 1 && precision <= 38 && scale >= 0 && scale <= precision)
        return "d:" + std::to_string(precision) + "," + std::to_string(scale);
      break;
    }
    default: break;
  }
  throw std::runtime_error("Sirius input supports signed integers, DECIMAL(<=38), DATE, CHAR/VARCHAR and FLOAT/DOUBLE");
}
struct InputTable {
  std::string name;
  const ObTableSchema *schema;
  std::vector<const ObColumnSchemaV2 *> columns;
  std::vector<arrow::Field> fields;
};
InputTable input_table(ObResultSet &result, const SubstraitScan &scan) {
  auto &ctx = result.get_exec_context();
  auto *guard = ctx.get_sql_ctx()->schema_guard_;
  const ObTableSchema *table = nullptr;
  if (!guard || guard->get_table_schema(scan.table_id, table) != OB_SUCCESS || !table)
    throw std::runtime_error("Cannot resolve Substrait input table schema");
  if (table->get_schema_version() != scan.table_schema_version)
    throw std::runtime_error("Substrait input schema changed; recompile the statement");
  if (!table->is_user_table() || table->is_index_table() || table->is_tmp_table()
      || table->get_database_id() != ctx.get_my_session()->get_database_id())
    throw std::runtime_error("Substrait input requires an ordinary table in the current database");

  InputTable input{text(table->get_table_name_str()), table, {}, {}};
  if (!identifier(input.name)) throw std::runtime_error("Substrait input requires lowercase table identifiers");
  input.columns.reserve(scan.column_count);
  input.fields.reserve(scan.column_count);
  for (size_t i = 0; i < scan.column_count; ++i) {
    const auto *column = table->get_column_schema(scan.column_ids[i]);
    if (!column || column->is_hidden() || column->is_generated_column())
      throw std::runtime_error("Substrait input requires ordinary columns with lowercase identifiers");
    auto name = text(column->get_column_name_str());
    if (!identifier(name))
      throw std::runtime_error("Substrait input requires ordinary columns with lowercase identifiers");
    input.columns.push_back(column);
    input.fields.push_back({std::move(name), format(*column), column->is_nullable()});
  }
  return input;
}

constexpr size_t max_batch_size = 16 * 1024 * 1024;
constexpr size_t target_batch_size = 4 * 1024 * 1024;
constexpr size_t checkpoint_target_batch_size = 12 * 1024 * 1024;
constexpr uint32_t max_batch_rows = 8192;
constexpr uint32_t checkpoint_pin_batch_rows = 262144;

constexpr int64_t storage_batch_rows = 1024;
constexpr size_t storage_datum_bytes = 64;
static_assert(sizeof(number::ObNumber::Desc) + sizeof(uint32_t) * number::ObNumber::MAX_STORE_LEN
              <= storage_datum_bytes);

// Scan expressions project into these frames. Copy string datums before fetching again.
struct StorageColumnFrame {
  ObDatum datums[storage_batch_rows];
  ObEvalInfo eval_info{};
  uint64_t evaluated[storage_batch_rows / 64]{};
  alignas(16) char values[storage_batch_rows][storage_datum_bytes];
};

struct StorageCursor {
  explicit StorageCursor(ObExecContext &ctx)
      : eval(ctx, &allocator), spec(allocator), pushdown(eval, spec),
        projector(allocator), table_param(allocator), expressions(allocator) {}

  ~StorageCursor() {
    if (rows) {
      const int status = service->revert_scan_iter(rows);
      if (status != OB_SUCCESS) LOG_WARN_RET(status, "Cannot release Sirius storage scan");
    }
  }

  int open(const InputTable &table, const SCN &snapshot) {
    const auto width = table.columns.size();
    column_frames = std::make_unique<StorageColumnFrame[]>(width);
    column_exprs = std::make_unique<ObExpr[]>(width);
    frames.resize(width);
    int ret = expressions.init(width);
    for (size_t i = 0; OB_SUCC(ret) && i < width; ++i) {
      const auto &column = *table.columns[i];
      auto &expr = column_exprs[i];
      const auto accuracy = column.get_accuracy();
      expr.type_ = T_COLUMN_REF;
      expr.obj_meta_ = column.get_meta_type();
      expr.obj_meta_.set_scale(accuracy.get_scale());
      expr.datum_meta_ = ObDatumMeta(column.get_data_type(), column.get_collation_type(),
                                     accuracy.get_scale(), accuracy.get_precision());
      expr.obj_datum_map_ = ObDatum::get_obj_datum_map_type(column.get_data_type());
      expr.frame_idx_ = i;
      expr.batch_result_ = true;
      expr.batch_idx_mask_ = UINT64_MAX;
      expr.datum_off_ = offsetof(StorageColumnFrame, datums);
      expr.eval_info_off_ = offsetof(StorageColumnFrame, eval_info);
      expr.eval_flags_off_ = offsetof(StorageColumnFrame, evaluated);
      expr.res_buf_off_ = offsetof(StorageColumnFrame, values);
      expr.res_buf_len_ = sizeof(column_frames[i].values[0]);
      frames[i] = reinterpret_cast<char *>(&column_frames[i]);
      if (OB_FAIL(expressions.push_back(&expr))) {
      } else if (OB_FAIL(param.column_ids_.push_back(column.get_column_id()))) {
      }
    }
    if (OB_FAIL(ret)) return ret;

    eval.frames_ = frames.data();
    eval.set_max_batch_size(storage_batch_rows);
    spec.max_batch_size_ = storage_batch_rows;
    spec.pd_storage_flag_.set_blockscan_pushdown(true);
    // The merge iterator's block-batch path requires the filter stage. This
    // cursor installs no predicate; all visible rows still flow to Sirius.
    spec.pd_storage_flag_.set_filter_pushdown(true);
    if (OB_FAIL(table_param.convert(*table.schema, param.column_ids_, spec.pd_storage_flag_))) return ret;

    param.tablet_id_ = table.schema->get_tablet_id();
    param.index_id_ = table.schema->get_table_id();
    param.schema_version_ = table.schema->get_schema_version();
    param.timeout_ = THIS_WORKER.get_timeout_ts();
    param.snapshot_.init_weak_read(snapshot);
    param.allocator_ = &allocator;
    param.scan_allocator_ = &scan_allocator;
    param.table_param_ = &table_param;
    param.reserved_cell_count_ = width;
    param.output_exprs_ = &expressions;
    param.op_ = &pushdown;
    param.row2exprs_projector_ = &projector;
    param.scan_flag_.scan_order_ = ObQueryFlag::Forward;
    param.table_scan_opt_.storage_rowsets_size_ = config::storage_rowsets_size();
    param.table_scan_opt_.io_read_batch_size_ = config::_io_read_batch_size();
    param.table_scan_opt_.io_read_gap_size_ =
        param.table_scan_opt_.io_read_batch_size_ * config::_io_read_redundant_limit_percentage() / 100;
    param.pd_storage_flag_ = spec.pd_storage_flag_.pd_flag_;
    ObNewRange range;
    range.table_id_ = param.index_id_;
    range.set_whole_range();
    if (OB_FAIL(param.key_ranges_.push_back(range))) return ret;
    service = share::server_service<ObITabletScan>();
    return service ? service->table_scan(param, rows) : OB_NOT_INIT;
  }

  int fetch() {
    int ret = OB_SUCCESS;
    count = 0;
    position = 0;
    if (OB_FAIL(THIS_WORKER.check_status())) {
    } else {
      ret = rows->get_next_rows(count, storage_batch_rows);
      if (ret == OB_ITER_END) {
        finished = true;
        ret = OB_SUCCESS;
      }
    }
    return ret;
  }

  ObArenaAllocator allocator;
  ObArenaAllocator scan_allocator;
  ObEvalCtx eval;
  ObPushdownExprSpec spec;
  ObPushdownOperator pushdown;
  storage::ObRow2ExprsProjector projector;
  ObTableParam table_param;
  ExprFixedArray expressions;
  storage::ObTableScanParam param;
  std::unique_ptr<StorageColumnFrame[]> column_frames;
  std::unique_ptr<ObExpr[]> column_exprs;
  std::vector<char *> frames;
  ObITabletScan *service = nullptr;
  ObNewRowIterator *rows = nullptr;
  int64_t count = 0;
  int64_t position = 0;
  bool finished = false;
};

struct InputCursor {
  sqlclient::ObISQLConnectionGuard connection;
  ObISQLClient::ReadResult read;
  std::unique_ptr<StorageCursor> storage;
  uint32_t batch_rows = max_batch_rows;
  bool eof = false;
};

int read_input_batch(const InputTable &table, InputCursor &cursor, arrow::Batch &batch) {
  if (cursor.eof) return OB_SUCCESS;
  int ret = OB_SUCCESS;
  auto *rows = cursor.read.get_result();
  if (!rows && !cursor.storage) return OB_ERR_UNEXPECTED;
  std::vector<SiriusBinaryColumn> buffers;
  size_t bytes = 4;
  const auto &columns = table.columns;
  for (const auto &field : table.fields) {
    const auto width = field.width();
    buffers.emplace_back(width, width == 0);
    bytes += buffers.back().size();
  }
  auto append_value = [&](size_t c, uint32_t row, const auto &value) -> int {
    constexpr bool from_storage = std::is_same_v<std::decay_t<decltype(value)>, ObDatum>;
    auto &buffer = buffers[c];
    const size_t before = buffer.size();
    const size_t value_bytes = buffer.variable
        ? (value.is_null() ? 0 : value.get_string().length())
        : buffer.width;
    if (value_bytes + (buffer.variable ? 4 : 0) + 1 > max_batch_size - bytes)
      throw std::length_error("Sirius input batch exceeds byte limit");
    buffer.mark(row, !value.is_null());
    if (!value.is_null()) {
      const auto type = columns[c]->get_data_type();
      if (buffer.variable) {
        const auto str = value.get_string(); buffer.values.append(str.ptr(), str.length());
      } else if (type == ObFloatType || type == ObDoubleType) {
        uint64_t bits = 0;
        if (type == ObFloatType) { const float v = value.get_float(); uint32_t b; std::memcpy(&b, &v, 4); bits = b; }
        else { const double v = value.get_double(); std::memcpy(&bits, &v, 8); }
        append_little_endian(buffer.values, bits, buffer.width);
      } else if (type == ObMySQLDateType || type == ObDateType) {
        int32_t date = 0;
        if (type == ObMySQLDateType) {
          const auto d = value.get_mysql_date();
          if (!d.year_ || !d.month_ || !d.day_) throw std::runtime_error("Zero/incomplete dates are not supported by Sirius");
          ret = ObTimeConverter::mdate_to_date(d, date, 0);
        } else date = value.get_date();
        append_little_endian(buffer.values, static_cast<uint32_t>(date), 4);
      } else if (buffer.width == 16) {
        const auto accuracy = columns[c]->get_accuracy();
        const auto meta = [&] {
          if constexpr (from_storage) return cursor.storage->column_exprs[c].obj_meta_;
          else return value.get_meta();
        }();
        if (meta.is_decimal_int() && meta.get_scale() == accuracy.get_scale()) {
          sirius_append_decimal_storage(buffer.values, value.get_decimal_int(), value.get_int_bytes());
        } else if (meta.is_number()) {
          const auto desc = value.get_number_desc();
          sirius_append_number_digits(buffer.values, value.get_number_digits(), desc.len_,
              number::ObNumber::get_decode_exp(desc.desc_), desc.sign_ == number::ObNumber::NEGATIVE,
              accuracy.get_precision(), accuracy.get_scale());
        } else if constexpr (!from_storage) {
          char text[256]; int64_t pos = 0;
          if (OB_SUCC(ret = value.print_plain_str_literal(text, sizeof(text), pos)))
            append_decimal128(buffer.values, text, pos, accuracy.get_precision(), accuracy.get_scale());
        } else {
          ret = OB_ERR_UNEXPECTED;
        }
      } else append_little_endian(buffer.values, static_cast<uint64_t>(value.get_int()), buffer.width);
    }
    buffer.finish(value.is_null());
    bytes += buffer.size() - before;
    return ret;
  };
  const auto target_bytes = cursor.storage ? checkpoint_target_batch_size : target_batch_size;
  while (OB_SUCC(ret) && !cursor.eof && batch.rows < cursor.batch_rows
         && bytes < target_bytes) {
    if (cursor.storage) {
      auto &storage = *cursor.storage;
      if (storage.position == storage.count) {
        if (storage.finished) {
          cursor.eof = true;
          break;
        }
        if (OB_FAIL(storage.fetch())) break;
      }
      for (; OB_SUCC(ret) && storage.position < storage.count &&
             batch.rows < cursor.batch_rows && bytes < target_bytes; ++storage.position) {
        for (size_t c = 0; OB_SUCC(ret) && c < columns.size(); ++c) {
          ret = append_value(c, batch.rows, storage.column_frames[c].datums[storage.position]);
        }
        if (OB_SUCC(ret)) ++batch.rows;
      }
      continue;
    }
    if (OB_FAIL(THIS_WORKER.check_status())) break;
    ret = rows->next();
    if (ret == OB_ITER_END) {
      cursor.eof = true;
      ret = OB_SUCCESS;
      break;
    }
    for (size_t c = 0; OB_SUCC(ret) && c < columns.size(); ++c) {
      ObObj value;
      if (OB_SUCC(ret = rows->get_obj(c, value))) {
        ret = append_value(c, batch.rows, value);
      }
    }
    if (OB_SUCC(ret)) ++batch.rows;
  }
  if (OB_SUCC(ret) && batch.rows) {
    for (auto &buffer : buffers) {
      batch.columns.push_back({std::move(buffer.validity), std::move(buffer.offsets),
                               std::move(buffer.values)});
    }
  }
  if (cursor.storage && cursor.eof) cursor.storage.reset();
  return ret;
}

int open_inner_input(ObExecContext &ctx, const InputTable &table, InputCursor &cursor) {
  int ret = query::ObInnerSQLConnectionAccess::create_connection_with_external_session(
      ctx.get_my_session(), cursor.connection);
  if (OB_FAIL(ret)) return ret;
  auto *connection = as_inner_sql_connection(cursor.connection.get_ptr());
  if (!connection) return OB_ERR_UNEXPECTED;
  connection->set_check_priv(true);
  ObSqlString sql;
  ret = sql.append("SELECT ");
  for (size_t i = 0; OB_SUCC(ret) && i < table.fields.size(); ++i) {
    ret = sql.append_fmt("%s`%s`", i == 0 ? "" : ", ", table.fields[i].name.c_str());
  }
  if (OB_SUCC(ret)) ret = sql.append_fmt(" FROM `%s`", table.name.c_str());
  if (OB_SUCC(ret)) ret = connection->execute_read(sql.string(), cursor.read);
  return ret;
}

int open_input(ObExecContext &ctx, const InputTable &table, InputCursor &cursor,
               int &source_status, ArrowArrayStream &stream, const SCN &checkpoint) {
  int ret = OB_SUCCESS;
  if (checkpoint.is_valid_and_not_min()) {
    cursor.storage = std::make_unique<StorageCursor>(ctx);
    ret = cursor.storage->open(table, checkpoint);
  } else {
    ret = open_inner_input(ctx, table, cursor);
  }
  if (OB_FAIL(ret)) return ret;

  arrow::Limits limits;
  limits.rows = cursor.batch_rows;
  limits.payload_bytes = max_batch_size - 4 - 12 * table.fields.size();
  auto reader = std::make_unique<arrow::Reader>(table.fields, limits,
      [&table, &cursor, &source_status](arrow::Batch &batch) {
        source_status = read_input_batch(table, cursor, batch);
        if (source_status != OB_SUCCESS)
          throw std::runtime_error("Sirius source scan failed: " + std::to_string(source_status));
        return batch.rows != 0;
      });
  arrow::Reader::export_stream(std::move(reader), stream);
  return OB_SUCCESS;
}

using ExecuteCheckpoint = decltype(&seekdb_sirius_owner_execute_checkpoint_v1);
using PinCheckpoint = decltype(&seekdb_sirius_owner_pin_checkpoint_v1);

struct OwnerLibrary {
  const SiriusOwnerApi *api;
  ExecuteCheckpoint execute_checkpoint;
  PinCheckpoint pin_checkpoint;
};

const OwnerLibrary &owner_library() {
#if defined(__linux__)
  static const auto owner = [] {
    const char *path = std::getenv("SEEKDB_SIRIUS_LIBRARY");
    if (!path || path[0] != '/')
      throw std::runtime_error("Set SEEKDB_SIRIUS_LIBRARY to the absolute path to libsirius");
    void *library = dlopen(path, RTLD_NOW | RTLD_LOCAL);
    if (!library) {
      const char *error = dlerror();
      throw std::runtime_error(error ? error : "Cannot load Sirius");
    }
    auto entry = reinterpret_cast<decltype(&seekdb_sirius_owner_api_v4)>(
        dlsym(library, "seekdb_sirius_owner_api_v4"));
    const auto *loaded = entry ? entry() : nullptr;
    if (!loaded || loaded->version != 4 || !loaded->execute) {
      dlclose(library);
      throw std::runtime_error("Sirius library does not provide the seekdb owner API v4");
    }
    auto execute_checkpoint = reinterpret_cast<ExecuteCheckpoint>(
        dlsym(library, "seekdb_sirius_owner_execute_checkpoint_v1"));
    auto pin_checkpoint = reinterpret_cast<PinCheckpoint>(
        dlsym(library, "seekdb_sirius_owner_pin_checkpoint_v1"));
    // Result and query context destructors can use the loaded library until shutdown.
    return OwnerLibrary{loaded, execute_checkpoint, pin_checkpoint};
  }();
  return owner;
#else
  throw std::runtime_error("Sirius owner-thread GPU execution requires Linux");
#endif
}

SCN configured_checkpoint(const SCN &current) {
  SCN checkpoint;
  if (const char *configured = std::getenv("SEEKDB_SIRIUS_CHECKPOINT_SCN")) {
    uint64_t scn = 0;
    const char *end = configured + std::strlen(configured);
    const auto parsed = std::from_chars(configured, end, scn);
    if (parsed.ec != std::errc{} || parsed.ptr != end ||
        checkpoint.convert_for_sql(scn) != OB_SUCCESS || !checkpoint.is_valid_and_not_min() ||
        checkpoint > current) {
      throw std::invalid_argument("Invalid SEEKDB_SIRIUS_CHECKPOINT_SCN for this query snapshot");
    }
  }
  return checkpoint;
}

void validate_checkpoint_table(const InputTable &table) {
  if (!table.schema->is_read_only() || table.schema->is_partitioned_table()
      || !table.schema->get_tablet_id().is_valid()) {
    throw std::invalid_argument("Sirius checkpoint scan requires a read-only, unpartitioned table");
  }
}

struct CheckpointInputs {
  explicit CheckpointInputs(const std::vector<InputTable> &tables)
      : column_ids(tables.size()) {
    identities.reserve(tables.size());
    for (size_t i = 0; i < tables.size(); ++i) {
      const auto &table = tables[i];
      auto &ids = column_ids[i];
      ids.reserve(table.columns.size());
      for (const auto *column : table.columns) ids.push_back(column->get_column_id());
      identities.push_back({table.schema->get_database_id(), table.schema->get_table_id(),
                            static_cast<uint64_t>(table.schema->get_schema_version()), ids.data()});
    }
  }
  std::vector<std::vector<uint64_t>> column_ids;
  std::vector<SiriusOwnerCheckpoint> identities;
};

struct SourceState {
  ObExecContext &ctx;
  const std::vector<InputTable> &tables;
  SCN checkpoint;
  int status = OB_SUCCESS;
  std::vector<std::unique_ptr<InputCursor>> cursors;
  std::array<bool, max_substrait_scans> opened{};
  uint32_t batch_rows = max_batch_rows;

  ~SourceState() {
    // Close nested SQL results in the reverse order they were opened.
    while (!cursors.empty()) cursors.pop_back();
  }
};

int open_scan(void *source, uint64_t id, ArrowArrayStream *stream) noexcept {
  auto &state = *static_cast<SourceState *>(source);
  try {
    state.status = THIS_WORKER.check_status();
    if (state.status != OB_SUCCESS) return state.status;
    if (!stream || stream->release || id >= state.tables.size() || state.opened[id])
      return state.status = OB_INVALID_ARGUMENT;
    auto cursor = std::make_unique<InputCursor>();
    cursor->batch_rows = state.batch_rows;
    state.status = open_input(state.ctx, state.tables[id], *cursor, state.status, *stream, state.checkpoint);
    if (state.status != OB_SUCCESS) return state.status;
    state.cursors.push_back(std::move(cursor));
    state.opened[id] = true;
  } catch (const std::bad_alloc &) {
    state.status = OB_ALLOCATE_MEMORY_FAILED;
  } catch (const std::exception &error) {
    state.status = OB_ERR_UNEXPECTED;
    LOG_WARN_RET(state.status, "Cannot open seekdb Arrow scan", "reason", error.what());
  } catch (...) {
    state.status = OB_ERR_UNEXPECTED;
  }
  return state.status;
}

int run_source(ObExecContext &ctx, const std::vector<InputTable> &tables, const SCN &checkpoint,
               const SiriusOwnerApi &api, SiriusOwnerRequest &request,
               ArrowArrayStream &output, char *error, size_t capacity,
               ExecuteCheckpoint execute_checkpoint = nullptr) {
  SourceState source{ctx, tables, checkpoint, OB_SUCCESS, {}};
  // After publishing a stream, retaining its cursor must not allocate.
  source.cursors.reserve(tables.size());
  request.source = &source;
  request.open_scan = open_scan;
  const int result = execute_checkpoint
      ? execute_checkpoint(&request, CheckpointInputs(tables).identities.data(), &output, error, capacity)
      : api.execute(&request, &output, error, capacity);
  if (result != 0) {
    if (source.status != OB_SUCCESS) return source.status;
    const int status = THIS_WORKER.check_status();
    return status == OB_SUCCESS ? OB_NOT_SUPPORTED : status;
  }
  return THIS_WORKER.check_status();
}

int execute_with_inputs(ObExecContext &ctx, const std::vector<InputTable> &tables,
                        const SCN &checkpoint, const SiriusOwnerApi &api, SiriusOwnerRequest &request,
                        ArrowArrayStream &output, char *error, size_t capacity) {
  if (checkpoint.is_valid_and_not_min()) {
    return run_source(ctx, tables, checkpoint, api, request, output, error, capacity);
  }
  int ret = OB_SUCCESS;
  sqlclient::ObISQLConnectionGuard connection;
  if (OB_FAIL(query::ObInnerSQLConnectionAccess::create_connection_with_external_session(
          ctx.get_my_session(), connection))) return ret;
  auto *inner = as_inner_sql_connection(connection.get_ptr());
  if (!inner) return OB_ERR_UNEXPECTED;
  ObSQLSessionInfo::StmtSavedValue saved;
  ObIInnerSQLConnection::SavedValue saved_connection;
  if (OB_FAIL(inner->begin_nested_session(saved, saved_connection, false))) return ret;

  {
    struct Restore {
      ObIInnerSQLConnection &connection;
      ObSQLSessionInfo::StmtSavedValue &session_state;
      ObIInnerSQLConnection::SavedValue &connection_state;
      const transaction::ObTxReadSnapshot *snapshot;
      int &status;
      ~Restore() {
        input_snapshot = snapshot;
        const int result = connection.end_nested_session(session_state, connection_state);
        if (status == OB_SUCCESS) status = result;
      }
    } restore{*inner, saved, saved_connection, input_snapshot, ret};
    input_snapshot = &ctx.get_das_ctx().get_snapshot();
    ret = run_source(ctx, tables, checkpoint, api, request, output, error, capacity);
  }
  return ret;
}

int decode_result_cell(const arrow::ResultFormat &format, const ArrowArray &column,
                       int64_t row, const ObField &field, ObArenaAllocator &allocator, ObObj &out) {
  row += column.offset;
  if (format.kind == 'n' || (column.buffers[0] && !arrow::result_bit(column.buffers[0], row))) {
    out.set_null();
    return OB_SUCCESS;
  }
  const auto *values = column.buffers[1];
  if (!values) return OB_ERR_UNEXPECTED;
  using arrow::result_value;
  ObObj input;
  // The caster copies DecimalInt payloads when the result itself is DecimalInt.
  alignas(16) __int128 decimal = 0;
  const auto target = field.type_.get_type();
  switch (format.kind) {
    case 'b': input.set_bool(arrow::result_bit(values, row)); break;
    case 'c': input.set_tinyint(result_value<int8_t>(values, row)); break;
    case 's': input.set_smallint(result_value<int16_t>(values, row)); break;
    case 'i': input.set_int32(result_value<int32_t>(values, row)); break;
    case 'l': input.set_int(result_value<int64_t>(values, row)); break;
    case 'C': input.set_utinyint(result_value<uint8_t>(values, row)); break;
    case 'S': input.set_usmallint(result_value<uint16_t>(values, row)); break;
    case 'I': input.set_uint32(result_value<uint32_t>(values, row)); break;
    case 'L': input.set_uint64(result_value<uint64_t>(values, row)); break;
    case 'f': input.set_float(result_value<float>(values, row)); break;
    case 'g': input.set_double(result_value<double>(values, row)); break;
    case 'D': {
      const auto days = result_value<int32_t>(values, row);
      if (target == ObMySQLDateType) {
        ObMySQLDate date;
        const int ret = ObTimeConverter::date_to_mdate(days, date);
        if (ret == OB_SUCCESS) out.set_mysql_date(date);
        return ret;
      }
      input.set_date(days);
      break;
    }
    case 'u': case 'U': {
      const bool large = format.kind == 'U';
      const int64_t begin = large ? result_value<int64_t>(values, row) : result_value<int32_t>(values, row);
      const int64_t end = large ? result_value<int64_t>(values, row + 1) : result_value<int32_t>(values, row + 1);
      if (begin < 0 || end < begin || (!column.buffers[2] && end != begin))
        return OB_ERR_UNEXPECTED;
      if (end - begin > std::numeric_limits<int32_t>::max()) return OB_SIZE_OVERFLOW;
      const auto *bytes = static_cast<const char *>(column.buffers[2]);
      input.set_varchar(ObString(static_cast<int32_t>(end - begin), bytes ? bytes + begin : ""));
      input.set_collation_type(CS_TYPE_UTF8MB4_BIN);
      break;
    }
    case 'd': {
      if (format.decimal_bytes == 4) decimal = result_value<int32_t>(values, row);
      else if (format.decimal_bytes == 8) decimal = result_value<int64_t>(values, row);
      else decimal = result_value<__int128>(values, row);
      // DuckDB exports HUGEINT (e.g. SUM of signed integers) as Decimal128.
      if (format.scale == 0 && ob_obj_type_class(target) == ObIntTC) {
        if (decimal < std::numeric_limits<int64_t>::min() || decimal > std::numeric_limits<int64_t>::max())
          return OB_SIZE_OVERFLOW;
        input.set_int(static_cast<int64_t>(decimal));
      } else if (format.scale == 0 && ob_obj_type_class(target) == ObUIntTC) {
        if (decimal < 0 || decimal > std::numeric_limits<uint64_t>::max()) return OB_SIZE_OVERFLOW;
        input.set_uint64(static_cast<uint64_t>(decimal));
      } else {
        input.set_decimal_int(sizeof(decimal), format.scale, reinterpret_cast<ObDecimalInt *>(&decimal));
      }
      break;
    }
    default: return OB_NOT_SUPPORTED;
  }
  ObAccuracy accuracy = field.accuracy_;
  ObCastCtx cast(&allocator, nullptr, CM_NONE, field.type_.get_collation_type(), &accuracy);
  return ObObjCaster::to_type(target, cast, input, out);
}
} // namespace

bool sirius_arrow_pin_enabled() {
  const char *value = std::getenv("SEEKDB_SIRIUS_ARROW_PIN");
  return value && std::string_view(value) == "1";
}

int pin_sirius_table(ObExecContext &ctx, const ObString &table_name, const ObString &columns) {
  auto *sql_ctx = ctx.get_sql_ctx();
  auto *session = ctx.get_my_session();
  if (!sql_ctx || !sql_ctx->schema_guard_ || !session) return OB_ERR_UNEXPECTED;
  if (sql_ctx->is_prepare_protocol_ || sql_ctx->is_text_ps_mode_) {
    LOG_USER_ERROR(OB_NOT_SUPPORTED, "Prepared CALL sirius_pin_table");
    return OB_NOT_SUPPORTED;
  }
  try {
    if (!identifier(text(table_name)))
      throw std::invalid_argument("Pin requires a lowercase table name in the current database");

    const ObTableSchema *schema = nullptr;
    int ret = sql_ctx->schema_guard_->get_table_schema(
        session->get_database_id(), table_name, false, schema);
    if (ret != OB_SUCCESS) return ret;
    if (!schema || !schema->is_user_table() || schema->is_index_table() || schema->is_tmp_table())
      throw std::invalid_argument("Pin requires an ordinary table in the current database");

    std::vector<InputTable> tables;
    auto &table = tables.emplace_back(InputTable{text(table_name), schema, {}, {}});
    std::string_view names(columns.ptr(), columns.length());
    while (true) {
      const auto comma = names.find(',');
      auto name = names.substr(0, comma);
      const auto first = name.find_first_not_of(" \t");
      const auto last = name.find_last_not_of(" \t");
      if (first != std::string_view::npos) name = name.substr(first, last - first + 1);
      if (!identifier(std::string(name)) || table.columns.size() >= 64)
        throw std::invalid_argument("Pin requires up to 64 lowercase column names");
      const auto *column = schema->get_column_schema(ObString(name.size(), name.data()));
      if (!column || column->is_hidden() || column->is_generated_column())
        throw std::invalid_argument("Unknown or unsupported pin column: " + std::string(name));
      if (std::find(table.columns.begin(), table.columns.end(), column) != table.columns.end())
        throw std::invalid_argument("Duplicate pin column: " + std::string(name));
      table.columns.push_back(column);
      table.fields.push_back({std::string(name), format(*column), column->is_nullable()});
      if (comma == std::string_view::npos) break;
      names.remove_prefix(comma + 1);
    }
    validate_checkpoint_table(table);

    auto *tx = data_plane::query_transaction_service();
    if (!tx) return OB_NOT_INIT;
    SCN current;
    ret = tx->get_read_snapshot_version(THIS_WORKER.get_timeout_ts(), current);
    if (ret != OB_SUCCESS) return ret;
    const auto checkpoint = configured_checkpoint(current);
    if (!checkpoint.is_valid_and_not_min())
      throw std::invalid_argument("Sirius pin requires SEEKDB_SIRIUS_CHECKPOINT_SCN");

    const auto &owner = owner_library();
    if (!owner.pin_checkpoint) throw std::runtime_error("Sirius library does not provide the Arrow checkpoint pin API");
    const auto snapshot = std::to_string(checkpoint.get_val_for_sql());
    const CheckpointInputs checkpoint_inputs(tables);
    std::vector<SiriusOwnerColumn> fields;
    fields.reserve(table.fields.size());
    for (const auto &field : table.fields)
      fields.push_back({field.name.c_str(), field.format.c_str()});
    const SiriusOwnerInput input{0, fields.data(), fields.size()};
    SourceState source{ctx, tables, checkpoint, OB_SUCCESS, {}};
    source.batch_rows = checkpoint_pin_batch_rows;
    source.cursors.reserve(1);
    const SiriusOwnerRequest request{nullptr, 0, &input, 1, snapshot.c_str(), 0,
        checkpoint_pin_batch_rows, max_batch_size, &source, open_scan};
    char error[1024]{};
    if (owner.pin_checkpoint(&request, checkpoint_inputs.identities.data(), error, sizeof(error)) != 0) {
      if (source.status != OB_SUCCESS) return source.status;
      LOG_USER_ERROR(OB_NOT_SUPPORTED, error);
      return OB_NOT_SUPPORTED;
    }
    return THIS_WORKER.check_status();
  } catch (const std::bad_alloc &) {
    return OB_ALLOCATE_MEMORY_FAILED;
  } catch (const std::exception &error) {
    LOG_USER_ERROR(OB_NOT_SUPPORTED, error.what());
    return OB_NOT_SUPPORTED;
  }
}

const transaction::ObTxReadSnapshot *sirius_input_snapshot() { return input_snapshot; }

int SiriusQueryResult::create_if_requested(ObResultSet &result, SiriusQueryResult *&out) {
  int ret = OB_SUCCESS;
  auto &ctx = result.get_exec_context();
  auto *session = ctx.get_my_session();
  int64_t backend = 0;
  auto *plan = result.get_physical_plan();
  if (OB_FAIL(session->get_sys_variable(SYS_VAR_EXECUTION_BACKEND, backend))) {
  } else if (plan->get_dependency_table_size() == 0) {
    // Keep control queries on the normal execution path.
  } else if (backend) {
    if (!plan->is_plain_select() || plan->has_for_update()
        || ctx.get_sql_ctx()->is_prepare_protocol_ || ctx.get_sql_ctx()->is_text_ps_mode_) {
      ret = OB_NOT_SUPPORTED;
      LOG_USER_ERROR(OB_NOT_SUPPORTED, "Sirius whole-query execution requires a plain, non-locking text SELECT");
    } else {
      void *memory = ctx.get_allocator().alloc(sizeof(SiriusQueryResult));
      if (!memory) ret = OB_ALLOCATE_MEMORY_FAILED;
      else out = new(memory) SiriusQueryResult(result, ctx.get_allocator());
    }
  }
  return ret;
}

int SiriusQueryResult::open(ObExecContext &ctx) {
  output_.reset();
  cells_allocator_.reuse();
  opened_ = false;
  int ret = THIS_WORKER.check_status();
  if (OB_FAIL(ret)) return ret;
  try {
    const auto *native_plan = result_.get_physical_plan()->get_substrait_plan();
    if (!native_plan) {
      LOG_USER_ERROR(OB_NOT_SUPPORTED, "Missing Substrait plan; recompile the statement");
      return OB_NOT_SUPPORTED;
    }
    std::vector<InputTable> tables;
    tables.reserve(native_plan->scan_count);
    std::vector<std::vector<SiriusOwnerColumn>> column_storage(native_plan->scan_count);
    std::vector<SiriusOwnerInput> inputs;
    inputs.reserve(native_plan->scan_count);
    for (size_t id = 0; id < native_plan->scan_count; ++id) {
      const auto &table = tables.emplace_back(input_table(result_, native_plan->scans[id]));
      auto &columns = column_storage[id];
      columns.reserve(table.fields.size());
      for (const auto &field : table.fields)
        columns.push_back({field.name.c_str(), field.format.c_str()});
      inputs.push_back({id, columns.data(), columns.size()});
    }
    const auto *fields = result_.get_field_columns();
    if (!fields || fields->count() < 1 || fields->count() > 1024) return OB_NOT_SUPPORTED;
    const auto &read_view = ctx.get_das_ctx().get_snapshot();
    const bool arrow_pin = sirius_arrow_pin_enabled();
    const auto checkpoint = configured_checkpoint(read_view.version());
    if (checkpoint.is_valid_and_not_min()) {
      for (size_t id = 0; id < tables.size(); ++id) {
        if (native_plan->scans[id].has_snapshot_query)
          throw std::invalid_argument("Sirius checkpoint scan reads the configured SCN; omit AS OF SNAPSHOT");
        validate_checkpoint_table(tables[id]);
      }
    }
    if (arrow_pin && !checkpoint.is_valid_and_not_min())
      throw std::invalid_argument("Sirius pin requires SEEKDB_SIRIUS_CHECKPOINT_SCN");
    const auto snapshot = checkpoint.is_valid_and_not_min()
        ? std::to_string(checkpoint.get_val_for_sql())
        : std::to_string(read_view.version().get_val_for_tx()) + ":" +
          std::to_string(read_view.tx_id().get_id()) + ":" +
          std::to_string(read_view.tx_seq().get_branch()) + ":" +
          std::to_string(read_view.tx_seq().get_seq());
    const auto substrait = bind_substrait_plan(
        *native_plan, ctx.get_physical_plan_ctx()->get_param_store());

    row_.count_ = fields->count();
    row_.cells_ = static_cast<ObObj *>(ctx.get_allocator().alloc(sizeof(ObObj) * row_.count_));
    if (!row_.cells_) return OB_ALLOCATE_MEMORY_FAILED;
    for (int64_t i = 0; i < row_.count_; ++i) new(row_.cells_ + i) ObObj();

    SiriusOwnerRequest request{
        substrait.data(), substrait.size(), inputs.data(), inputs.size(),
        snapshot.c_str(), static_cast<size_t>(fields->count()), max_batch_rows, max_batch_size,
        nullptr, nullptr};
    char error[1024]{};
    const auto &owner = owner_library();
    if (arrow_pin) {
      if (!owner.execute_checkpoint)
        throw std::runtime_error("Sirius library does not provide the Arrow checkpoint pin API");
      ret = run_source(ctx, tables, checkpoint, *owner.api, request, output_.stream(),
                       error, sizeof(error), owner.execute_checkpoint);
    } else {
      ret = execute_with_inputs(ctx, tables, checkpoint, *owner.api, request,
                                output_.stream(), error, sizeof(error));
    }
    if (OB_FAIL(ret)) {
      output_.reset();
      LOG_WARN("Sirius owner-thread execution failed", K(ret), "reason", error);
      if (ret == OB_NOT_SUPPORTED && error[0]) LOG_USER_ERROR(OB_NOT_SUPPORTED, error);
    } else {
      output_.bind(fields->count());
      opened_ = true;
      LOG_INFO("Sirius owner-thread GPU execution completed");
    }
  } catch (const std::bad_alloc &) {
    output_.reset();
    ret = OB_ALLOCATE_MEMORY_FAILED;
  } catch (const std::exception &error) {
    output_.reset();
    ret = OB_NOT_SUPPORTED;
    LOG_WARN("Sirius owner-thread execution failed", K(ret), "reason", error.what());
    LOG_USER_ERROR(OB_NOT_SUPPORTED, error.what());
  }
  return ret;
}

int SiriusQueryResult::get_next_row(ObExecContext &ctx, const ObNewRow *&row) {
  UNUSED(ctx);
  row = &row_;
  int ret = THIS_WORKER.check_status();
  if (OB_FAIL(ret)) {
    output_.reset();
    return ret;
  }
  if (!opened_) return OB_NOT_INIT;
  if (!output_.stream().release) return OB_ITER_END;

  try {
    if (!output_.next_row()) {
      output_.reset();
      return OB_ITER_END;
    }
    const auto *fields = result_.get_field_columns();
    cells_allocator_.reuse();
    for (int64_t c = 0; OB_SUCC(ret) && c < row_.count_; ++c) {
      ret = decode_result_cell(output_.format(c), output_.column(c), output_.row(),
                               fields->at(c), cells_allocator_, row_.cells_[c]);
    }
  } catch (const std::bad_alloc &) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
  } catch (const std::exception &error) {
    ret = OB_NOT_SUPPORTED;
    LOG_WARN("Sirius result fetch failed", "reason", error.what());
    LOG_USER_ERROR(OB_NOT_SUPPORTED, error.what());
  }
  if (OB_FAIL(ret)) output_.reset();
  return ret;
}

int SiriusQueryResult::close(ObExecContext &ctx) {
  UNUSED(ctx);
  output_.reset();
  cells_allocator_.reuse();
  opened_ = false;
  return OB_SUCCESS;
}
} }
