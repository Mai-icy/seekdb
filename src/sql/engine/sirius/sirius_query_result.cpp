// Copyright (c) 2026 OceanBase.
// SPDX-License-Identifier: Apache-2.0
#define USING_LOG_PREFIX SQL_ENG
#include "sirius_query_result.h"
#include "sirius_plan_export.h"
#include "sirius_binary_column.h"
#include "arrow_scan_reader.h"
#include "common/timezone/ob_time_convert.h"
#include "sql/ob_result_set.h"
#include "sql/ob_sql_context.h"
#include "sql/engine/ob_physical_plan.h"
#include "sql/session/ob_sql_session_info.h"
#include "sql/session/ob_inner_sql_connection.h"
#include "query/session/ob_inner_sql_connection_access.h"
#include "share/schema/ob_schema_getter_guard.h"
#include "share/schema/ob_table_schema.h"
#include "share/object/ob_obj_cast.h"
#include "common/mysqlclient/ob_mysql_result.h"
#include "lib/string/ob_sql_string.h"
#include <algorithm>
#include <set>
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
  std::vector<const ObColumnSchemaV2 *> columns;
};
std::vector<InputTable> input_tables(ObResultSet &result) {
  auto &ctx = result.get_exec_context();
  auto *guard = ctx.get_sql_ctx()->schema_guard_;
  auto *session = ctx.get_my_session();
  std::vector<InputTable> tables;
  std::set<uint64_t> ids;
  const auto &dependencies = result.get_physical_plan()->get_dependency_table();
  for (int64_t i = 0; i < dependencies.count(); ++i) {
    const auto &dependency = dependencies.at(i);
    if (dependency.get_type() != DEPENDENCY_TABLE) continue;
    const ObTableSchema *table = nullptr;
    const int status = guard->get_table_schema(dependency.get_object_id(), table);
    if (status != OB_SUCCESS || !table) throw std::runtime_error("Cannot resolve Sirius input table schema");
    if (table->is_index_table()) continue;
    if (!table->is_user_table() || table->is_tmp_table()
        || table->get_database_id() != session->get_database_id())
      throw std::runtime_error("Sirius whole-query input requires ordinary tables in the current database");
    if (!ids.insert(table->get_table_id()).second) continue;
    InputTable input{text(table->get_table_name_str()), {}};
    if (!identifier(input.name)) throw std::runtime_error("Sirius input table names must be lowercase identifiers");
    for (auto it = table->column_begin(); it != table->column_end(); ++it) {
      const auto *column = *it;
      if (column->is_hidden()) continue;
      if (column->is_generated_column() || !identifier(text(column->get_column_name_str())))
        throw std::runtime_error("Sirius input requires ordinary columns with lowercase identifiers");
      (void)format(*column);
      input.columns.push_back(column);
    }
    if (input.columns.empty() || input.columns.size() > 64)
      throw std::runtime_error("Sirius input requires 1..64 columns per table");
    tables.push_back(std::move(input));
  }
  if (tables.empty() || tables.size() > 64) throw std::runtime_error("Sirius query requires 1..64 input tables");
  return tables;
}

constexpr size_t max_batch_size = 16 * 1024 * 1024;
constexpr size_t target_batch_size = 4 * 1024 * 1024;
constexpr uint32_t max_batch_rows = 8192;

struct InputCursor {
  sqlclient::ObISQLConnectionGuard connection;
  ObISQLClient::ReadResult read;
  std::vector<uint32_t> selection;
  std::vector<const ObColumnSchemaV2 *> columns;
  std::vector<arrow::Field> fields;
  ArrowArrayStream stream{};
  bool eof = false;

  ~InputCursor() {
    if (stream.release) stream.release(&stream);
  }
};

int read_input_batch(InputCursor &cursor, arrow::Batch &batch) {
  int ret = OB_SUCCESS;
  auto *rows = cursor.read.get_result();
  if (!rows) return OB_ERR_UNEXPECTED;
  std::vector<SiriusBinaryColumn> buffers;
  size_t bytes = 4;
  const auto &columns = cursor.columns;
  for (const auto &field : cursor.fields) {
    const auto width = field.width();
    buffers.emplace_back(width, width == 0);
    bytes += buffers.back().size();
  }
  auto append_obj = [&](size_t c, uint32_t row, const ObObj &value) -> int {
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
        sirius_append_le(buffer.values, bits, buffer.width);
      } else if (type == ObMySQLDateType || type == ObDateType) {
        int32_t date = 0;
        if (type == ObMySQLDateType) {
          const auto d = value.get_mysql_date();
          if (!d.year_ || !d.month_ || !d.day_) throw std::runtime_error("Zero/incomplete dates are not supported by Sirius");
          ret = ObTimeConverter::mdate_to_date(d, date, 0);
        } else date = value.get_date();
        sirius_append_le(buffer.values, static_cast<uint32_t>(date), 4);
      } else if (buffer.width == 16) {
        const auto accuracy = columns[c]->get_accuracy();
        if (value.is_decimal_int() && value.get_scale() == accuracy.get_scale()) {
          sirius_append_decimal_storage(buffer.values, value.get_decimal_int(), value.get_int_bytes());
        } else if (value.is_number()) {
          const auto desc = value.get_number_desc();
          sirius_append_number_digits(buffer.values, value.get_number_digits(), desc.len_,
              number::ObNumber::get_decode_exp(desc.desc_), desc.sign_ == number::ObNumber::NEGATIVE,
              accuracy.get_precision(), accuracy.get_scale());
        } else {
          char text[256]; int64_t pos = 0;
          if (OB_SUCC(ret = value.print_plain_str_literal(text, sizeof(text), pos)))
            sirius_append_decimal(buffer.values, text, pos, accuracy.get_precision(), accuracy.get_scale());
        }
      } else sirius_append_le(buffer.values, static_cast<uint64_t>(value.get_int()), buffer.width);
    }
    buffer.finish(value.is_null());
    bytes += buffer.size() - before;
    return ret;
  };
  while (OB_SUCC(ret) && !cursor.eof && batch.rows < max_batch_rows
         && bytes < target_batch_size) {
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
        ret = append_obj(c, batch.rows, value);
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
  return ret;
}

int open_input(ObExecContext &ctx, const InputTable &table, InputCursor &cursor,
               int &source_status) {
  int ret = query::ObInnerSQLConnectionAccess::create_connection_with_external_session(
      ctx.get_my_session(), cursor.connection);
  if (OB_FAIL(ret)) return ret;
  auto *connection = as_inner_sql_connection(cursor.connection.get_ptr());
  if (!connection) return OB_ERR_UNEXPECTED;
  connection->set_check_priv(true);
  ObSqlString sql;
  ret = sql.append("SELECT ");
  for (const auto index : cursor.selection) {
    const auto *column = table.columns[index];
    const auto name = column->get_column_name_str();
    if (OB_FAIL(ret)) return ret;
    ret = sql.append_fmt("%s`%.*s`", cursor.fields.empty() ? "" : ", ", name.length(), name.ptr());
    cursor.columns.push_back(column);
    cursor.fields.push_back({text(name), format(*column), column->is_nullable()});
  }
  if (OB_SUCC(ret)) ret = sql.append_fmt(" FROM `%s`", table.name.c_str());
  if (OB_SUCC(ret)) ret = connection->execute_read(sql.string(), cursor.read);
  if (OB_FAIL(ret)) return ret;

  arrow::Limits limits;
  limits.rows = max_batch_rows;
  limits.payload_bytes = max_batch_size - 4 - 12 * cursor.fields.size();
  auto reader = std::make_unique<arrow::Reader>(cursor.fields, limits, [&cursor, &source_status](arrow::Batch &batch) {
        source_status = read_input_batch(cursor, batch);
        if (source_status != OB_SUCCESS)
          throw std::runtime_error("Sirius source scan failed: " + std::to_string(source_status));
        return batch.rows != 0;
      });
  arrow::Reader::export_stream(std::move(reader), cursor.stream);
  return OB_SUCCESS;
}

const SiriusOwnerApi &owner_api() {
#if defined(__linux__)
  static const auto *api = [] {
    const char *path = std::getenv("SEEKDB_SIRIUS_LIBRARY");
    if (!path || path[0] != '/')
      throw std::runtime_error("Set SEEKDB_SIRIUS_LIBRARY to the absolute path to libsirius");
    void *library = dlopen(path, RTLD_NOW | RTLD_LOCAL);
    if (!library) {
      const char *error = dlerror();
      throw std::runtime_error(error ? error : "Cannot load Sirius");
    }
    auto entry = reinterpret_cast<decltype(&seekdb_sirius_owner_api_v2)>(
        dlsym(library, "seekdb_sirius_owner_api_v2"));
    const auto *loaded = entry ? entry() : nullptr;
    if (!loaded || loaded->version != 2 || !loaded->execute || !loaded->next || !loaded->release) {
      dlclose(library);
      throw std::runtime_error("Sirius library does not provide the seekdb owner API v2");
    }
    // Result and query context destructors can use the loaded library until shutdown.
    return loaded;
  }();
  return *api;
#else
  throw std::runtime_error("Sirius owner-thread GPU execution requires Linux");
#endif
}

struct SourceState {
  ObExecContext &ctx;
  const std::vector<InputTable> &tables;
  int status = OB_SUCCESS;
  std::unique_ptr<InputCursor> cursor;
};

int open_scan(void *source, size_t table, const uint32_t *selection, size_t width,
              ArrowArrayStream *stream) noexcept {
  auto &state = *static_cast<SourceState *>(source);
  try {
    state.status = THIS_WORKER.check_status();
    if (state.status != OB_SUCCESS) return state.status;
    if (!stream || !selection || state.cursor || table >= state.tables.size() || !width ||
        width > state.tables[table].columns.size()) return state.status = OB_INVALID_ARGUMENT;

    auto cursor = std::make_unique<InputCursor>();
    for (size_t i = 0; i < width; ++i) {
      if (selection[i] >= state.tables[table].columns.size() ||
          std::find(cursor->selection.begin(), cursor->selection.end(), selection[i]) !=
              cursor->selection.end()) return state.status = OB_INVALID_ARGUMENT;
      cursor->selection.push_back(selection[i]);
    }
    state.status = open_input(state.ctx, state.tables[table], *cursor, state.status);
    if (state.status != OB_SUCCESS) return state.status;
    *stream = cursor->stream;
    cursor->stream = {};
    state.cursor = std::move(cursor);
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

int execute_with_inputs(ObExecContext &ctx, const std::vector<InputTable> &tables,
                        const SiriusOwnerApi &api, SiriusOwnerRequest &request,
                        SiriusOwnerResult *&handle, char *error, size_t capacity) {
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
    SourceState source{ctx, tables, OB_SUCCESS, {}};
    request.source = &source;
    request.open_scan = open_scan;
    if (api.execute(&request, &handle, error, capacity) != 0) {
      ret = source.status;
      if (ret == OB_SUCCESS) ret = THIS_WORKER.check_status();
      if (ret == OB_SUCCESS) ret = OB_NOT_SUPPORTED;
    } else {
      ret = THIS_WORKER.check_status();
    }
  }
  return ret;
}
} // namespace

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

SiriusQueryResult::~SiriusQueryResult() {
  release_result();
}

void SiriusQueryResult::release_result() {
  if (handle_) {
    api_->release(handle_);
    handle_ = nullptr;
  }
}

int SiriusQueryResult::open(ObExecContext &ctx) {
  release_result();
  cells_allocator_.reuse();
  opened_ = false;
  int ret = THIS_WORKER.check_status();
  if (OB_FAIL(ret)) return ret;
  try {
    const auto *native_plan = result_.get_physical_plan()->get_sirius_plan();
    if (!native_plan) {
      LOG_USER_ERROR(OB_NOT_SUPPORTED, "Missing seekdb native Sirius plan; recompile the statement");
      return OB_NOT_SUPPORTED;
    }
    const auto tables = input_tables(result_);
    const auto *fields = result_.get_field_columns();
    if (!fields || fields->count() < 1 || fields->count() > 1024) return OB_NOT_SUPPORTED;
    const auto &read_view = ctx.get_das_ctx().get_snapshot();
    const auto snapshot = std::to_string(read_view.version().get_val_for_tx()) + ":" +
                          std::to_string(read_view.tx_id().get_id()) + ":" +
                          std::to_string(read_view.tx_seq().get_branch()) + ":" +
                          std::to_string(read_view.tx_seq().get_seq());
    struct Column {
      std::string name;
      std::string format;
    };
    std::vector<std::vector<Column>> column_text(tables.size());
    std::vector<std::vector<SiriusOwnerColumn>> columns(tables.size());
    std::vector<SiriusOwnerTable> table_views;
    for (size_t i = 0; i < tables.size(); ++i) {
      for (const auto *column : tables[i].columns)
        column_text[i].push_back({text(column->get_column_name_str()), format(*column)});
      for (const auto &column : column_text[i])
        columns[i].push_back({column.name.c_str(), column.format.c_str()});
      table_views.push_back({tables[i].name.c_str(), columns[i].data(), columns[i].size()});
    }

    const auto &parameter_store = ctx.get_physical_plan_ctx()->get_param_store();
    std::vector<SiriusPlanValue> parameters;
    parameters.reserve(parameter_store.count());
    for (int64_t i = 0; i < parameter_store.count(); ++i)
      parameters.push_back(sirius_plan_value(parameter_store.at(i), ctx.get_allocator()));

    cells_.resize(fields->count());
    row_.count_ = fields->count();
    row_.cells_ = static_cast<ObObj *>(ctx.get_allocator().alloc(sizeof(ObObj) * row_.count_));
    if (!row_.cells_) return OB_ALLOCATE_MEMORY_FAILED;
    for (int64_t i = 0; i < row_.count_; ++i) new(row_.cells_ + i) ObObj();

    api_ = &owner_api();
    SiriusOwnerRequest request{
        native_plan, parameters.data(), parameters.size(), table_views.data(), table_views.size(),
        snapshot.c_str(), static_cast<size_t>(fields->count()), max_batch_rows, max_batch_size,
        nullptr, nullptr};
    char error[1024]{};
    if (OB_FAIL(execute_with_inputs(ctx, tables, *api_, request, handle_, error, sizeof(error)))) {
      release_result();
      LOG_WARN("Sirius owner-thread execution failed", K(ret), "reason", error);
      if (ret == OB_NOT_SUPPORTED && error[0]) LOG_USER_ERROR(OB_NOT_SUPPORTED, error);
    } else {
      opened_ = true;
      LOG_INFO("Sirius owner-thread GPU execution completed");
    }
  } catch (const std::bad_alloc &) {
    release_result();
    ret = OB_ALLOCATE_MEMORY_FAILED;
  } catch (const std::exception &error) {
    release_result();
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
    release_result();
    return ret;
  }
  if (!opened_) return OB_NOT_INIT;
  if (!handle_) return OB_ITER_END;

  char error[1024]{};
  const int status = api_->next(handle_, cells_.data(), cells_.size(), error, sizeof(error));
  if (status <= 0) {
    release_result();
    if (status == 0) return OB_ITER_END;
    LOG_WARN("Sirius result fetch failed", "reason", error);
    LOG_USER_ERROR(OB_NOT_SUPPORTED, error);
    return OB_NOT_SUPPORTED;
  }

  const auto *fields = result_.get_field_columns();
  cells_allocator_.reuse();
  for (int64_t c = 0; OB_SUCC(ret) && c < row_.count_; ++c) {
    const auto &cell = cells_[c];
    if (cell.is_null) {
      row_.cells_[c].set_null();
    } else if (cell.size > static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
      ret = OB_SIZE_OVERFLOW;
    } else {
      ObObj input;
      input.set_varchar(ObString(static_cast<int32_t>(cell.size), cell.data));
      input.set_collation_type(CS_TYPE_UTF8MB4_BIN);
      ObAccuracy accuracy = fields->at(c).accuracy_;
      ObCastCtx cast(&cells_allocator_, nullptr, CM_NONE,
                     fields->at(c).type_.get_collation_type(), &accuracy);
      ret = ObObjCaster::to_type(fields->at(c).type_.get_type(), cast, input, row_.cells_[c]);
    }
  }
  if (OB_FAIL(ret)) release_result();
  return ret;
}

int SiriusQueryResult::close(ObExecContext &ctx) {
  UNUSED(ctx);
  release_result();
  cells_allocator_.reuse();
  opened_ = false;
  return OB_SUCCESS;
}
} }
