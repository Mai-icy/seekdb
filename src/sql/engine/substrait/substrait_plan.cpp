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
#include <substrait/plan.pb.h>

#include "substrait_plan.h"
#include "common/timezone/ob_time_convert.h"
#include "lib/charset/ob_charset.h"
#include "lib/ob_date_unit_type.h"
#include "share/schema/ob_table_schema.h"
#include "sql/engine/basic/decimal128_encoding.h"
#include "sql/optimizer/ob_join_order.h"
#include "sql/optimizer/ob_log_distinct.h"
#include "sql/optimizer/ob_log_group_by.h"
#include "sql/optimizer/ob_log_join.h"
#include "sql/optimizer/ob_log_limit.h"
#include "sql/optimizer/ob_log_plan.h"
#include "sql/optimizer/ob_log_sort.h"
#include "sql/optimizer/ob_log_subplan_scan.h"
#include "sql/optimizer/ob_log_table_scan.h"
#include "sql/optimizer/ob_log_temp_table_access.h"
#include "sql/optimizer/ob_log_window_function.h"
#include "sql/resolver/dml/ob_select_stmt.h"

#include <algorithm>
#include <charconv>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <map>
#include <new>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <vector>

namespace oceanbase::sql {
using namespace common;
using namespace share::schema;
namespace {

constexpr size_t max_plan_bytes = 16 * 1024 * 1024;
constexpr auto nullable = ::substrait::Type::NULLABILITY_NULLABLE;
using Type = ::substrait::Type;
using Expression = ::substrait::Expression;
using Columns = std::vector<const ObRawExpr *>;
using Join = ::substrait::JoinRel;

void set_type(Type &out, ObObjType kind, int32_t precision, int32_t scale)
{
  switch (kind) {
    case ObNullType: case ObIntType: out.mutable_i64()->set_nullability(nullable); return;
    case ObTinyIntType: out.mutable_i8()->set_nullability(nullable); return;
    case ObSmallIntType: out.mutable_i16()->set_nullability(nullable); return;
    case ObMediumIntType: case ObInt32Type: out.mutable_i32()->set_nullability(nullable); return;
    case ObFloatType: out.mutable_fp32()->set_nullability(nullable); return;
    case ObDoubleType: out.mutable_fp64()->set_nullability(nullable); return;
    case ObMySQLDateType: case ObDateType: out.mutable_date()->set_nullability(nullable); return;
    case ObCharType: case ObVarcharType: out.mutable_string()->set_nullability(nullable); return;
    case ObNumberType: case ObDecimalIntType:
      if (precision > 0 && scale >= 0 && scale <= std::min<int32_t>(38, precision)) {
        auto *decimal = out.mutable_decimal();
        decimal->set_precision(std::min<int32_t>(38, precision));
        decimal->set_scale(scale);
        decimal->set_nullability(nullable);
        return;
      }
      // An unqualified NUMBER literal is resolved to a concrete DECIMAL
      // from its text when the template is bound.
      if (kind == ObNumberType && precision <= 0) return;
      break;
    default: break;
  }
  throw std::runtime_error("Unsupported Substrait type " + std::to_string(kind));
}

void set_expression_type(Type &out, const ObRawExpr &expr)
{
  const auto &type = expr.get_result_type();
  set_type(out, type.get_type(), type.get_precision(), type.get_scale());
}

int integer_width(ObObjType kind)
{
  switch (kind) {
    case ObTinyIntType: return 8;
    case ObSmallIntType: return 16;
    case ObMediumIntType: case ObInt32Type: return 32;
    case ObNullType: case ObIntType: return 64;
    default: return 0;
  }
}

std::string numeric_text(const ObObj &value)
{
  char buffer[256];
  int64_t length = 0;
  if (!value.is_numeric_type() ||
      value.print_plain_str_literal(buffer, sizeof(buffer), length) != OB_SUCCESS)
    throw std::runtime_error("Cannot encode Substrait numeric literal");
  return {buffer, static_cast<size_t>(length)};
}

int64_t signed_value(const ObObj &value)
{
  if (ob_is_int_tc(value.get_type())) return value.get_int();
  const auto text = numeric_text(value);
  int64_t out = 0;
  const auto result = std::from_chars(text.data(), text.data() + text.size(), out);
  if (result.ec != std::errc() || result.ptr != text.data() + text.size())
    throw std::runtime_error("Expected a signed integer Substrait literal");
  return out;
}

template <class Integer>
Integer narrow(int64_t value)
{
  if (value < std::numeric_limits<Integer>::min() || value > std::numeric_limits<Integer>::max())
    throw std::overflow_error("Substrait literal exceeds its declared type");
  return static_cast<Integer>(value);
}

void set_decimal_literal(Expression::Literal &out, std::string_view text, int precision, int scale)
{
  if (precision < 1 || precision > 38 || scale < 0 || scale > precision)
    throw std::runtime_error("Substrait DECIMAL exceeds the Decimal128 envelope");
  std::string bytes;
  append_decimal128(bytes, text.data(), text.size(), precision, scale);
  auto *decimal = out.mutable_decimal();
  decimal->set_value(std::move(bytes));
  decimal->set_precision(precision);
  decimal->set_scale(scale);
}

void set_literal(Expression::Literal &out, const ObObj &value, const Type &type)
{
  if (value.is_null()) {
    if (type.kind_case() == Type::KIND_NOT_SET)
      throw std::runtime_error("Cannot encode an untyped NULL Substrait literal");
    out.mutable_null()->CopyFrom(type);
    return;
  }

  switch (type.kind_case()) {
    case Type::kString: {
      if (!value.is_string_type()) throw std::runtime_error("Expected a Substrait string literal");
      const auto text = value.get_string();
      int64_t valid = 0;
      if (text.length() > max_plan_bytes ||
          (text.length() && (ObCharset::well_formed_len(CS_TYPE_UTF8MB4_BIN, text.ptr(),
               text.length(), valid) != OB_SUCCESS || valid != text.length())))
        throw std::runtime_error("Invalid UTF-8 in Substrait string literal");
      out.set_string(text.length() ? std::string(text.ptr(), text.length()) : std::string{});
      return;
    }
    case Type::kI8: out.set_i8(narrow<int8_t>(signed_value(value))); return;
    // The reader supports the I16 type and imports I32 literals.
    case Type::kI16: out.set_i32(narrow<int16_t>(signed_value(value))); return;
    case Type::kI32: out.set_i32(narrow<int32_t>(signed_value(value))); return;
    case Type::kI64: out.set_i64(signed_value(value)); return;
    case Type::kFp32:
      if (value.get_type() == ObFloatType) { out.set_fp32(value.get_float()); return; }
      break;
    case Type::kFp64:
      if (value.get_type() == ObDoubleType) { out.set_fp64(value.get_double()); return; }
      break;
    case Type::kDate: {
      int32_t days = 0;
      if (value.is_string_type()) {
        const auto date = value.get_string();
        const std::string_view iso(date.ptr(), date.length());
        if (iso.size() != 10 || iso[4] != '-' || iso[7] != '-' ||
            iso.substr(0, 4) == "0000" || iso.substr(5, 2) == "00" ||
            iso.substr(8, 2) == "00" || ObTimeConverter::str_to_date(date, days) != OB_SUCCESS)
          throw std::runtime_error("Substrait date casts require YYYY-MM-DD");
      } else if (value.get_type() == ObMySQLDateType) {
        const auto date = value.get_mysql_date();
        if (!date.year_ || !date.month_ || !date.day_ ||
            ObTimeConverter::mdate_to_date(date, days, 0) != OB_SUCCESS)
          throw std::runtime_error("Invalid MySQL DATE in Substrait literal");
      } else {
        days = value.is_date() ? value.get_date() : narrow<int32_t>(signed_value(value));
      }
      out.set_date(days);
      return;
    }
    case Type::kDecimal: case Type::KIND_NOT_SET: {
      const auto text = numeric_text(value);
      const auto dot = text.find('.');
      const size_t sign = !text.empty() && (text.front() == '-' || text.front() == '+');
      const size_t scale = type.has_decimal() ? type.decimal().scale() :
          (dot == std::string::npos ? 0 : text.size() - dot - 1);
      const size_t precision = type.has_decimal() ? type.decimal().precision() :
          std::max<size_t>(1, text.size() - sign - (dot != std::string::npos));
      set_decimal_literal(out, text, precision, scale);
      return;
    }
    default: break;
  }
  throw std::runtime_error("Unsupported Substrait literal");
}

struct ScalarFunction {
  const char *name;
  const char *family;
};

ScalarFunction scalar_function(ObItemType kind)
{
  switch (kind) {
    case T_OP_EQ: return {"equal", "functions_comparison"};
    case T_OP_NE: return {"not_equal", "functions_comparison"};
    case T_OP_LT: return {"lt", "functions_comparison"};
    case T_OP_LE: return {"lte", "functions_comparison"};
    case T_OP_GT: return {"gt", "functions_comparison"};
    case T_OP_GE: return {"gte", "functions_comparison"};
    case T_OP_NSEQ: return {"is_not_distinct_from", "functions_comparison"};
    case T_OP_BTW: return {"between", "functions_comparison"};
    case T_OP_AND: return {"and", "functions_boolean"};
    case T_OP_OR: return {"or", "functions_boolean"};
    case T_OP_NOT: return {"not", "functions_boolean"};
    case T_OP_IS: return {"is_null", "functions_comparison"};
    case T_OP_IS_NOT: return {"is_not_null", "functions_comparison"};
    case T_OP_MUL: return {"multiply", "functions_arithmetic"};
    case T_OP_ADD: return {"add", "functions_arithmetic"};
    case T_OP_MINUS: return {"subtract", "functions_arithmetic"};
    case T_OP_AGG_DIV:
    case T_OP_DIV: return {"sirius_decimal_divide", "functions_arithmetic"};
    case T_OP_LIKE: return {"like", "functions_string"};
    case T_FUN_SYS_SUBSTR: return {"substring", "functions_string"};
    case T_FUN_SYS_YEAR: return {"year", "functions_datetime"};
    case T_FUN_SYS_EXTRACT: return {"extract", "functions_datetime"};
    default: throw std::runtime_error("Unsupported Substrait expression " + std::to_string(kind));
  }
}

bool is_comparison(ObItemType kind)
{
  return kind == T_OP_EQ || kind == T_OP_NE || kind == T_OP_LT || kind == T_OP_LE
      || kind == T_OP_GT || kind == T_OP_GE || kind == T_OP_NSEQ || kind == T_OP_BTW;
}

bool is_decimal(ObObjType type)
{
  return type == ObNumberType || type == ObDecimalIntType;
}

bool widens_decimal(const ObExprResType &source, const ObExprResType &target)
{
  return is_decimal(source.get_type()) && is_decimal(target.get_type()) &&
      source.get_precision() > 0 && target.get_scale() >= source.get_scale() &&
      target.get_precision() - target.get_scale() >= source.get_precision() - source.get_scale();
}

bool is_division(ObItemType kind)
{
  return kind == T_OP_DIV || kind == T_OP_AGG_DIV;
}

void include_range_columns(const ObRawExpr *expr, uint64_t table, Columns &columns)
{
  if (expr->is_exec_param_expr()) return;
  if (expr->is_column_ref_expr()) {
    const auto &column = *static_cast<const ObColumnRefRawExpr *>(expr);
    if (column.get_table_id() == table && std::find(columns.begin(), columns.end(), expr) == columns.end())
      columns.push_back(expr);
    return;
  }
  for (int64_t i = 0; i < expr->get_param_count(); ++i)
    include_range_columns(expr->get_param_expr(i), table, columns);
}

bool is_optimizer_filter(ObItemType kind)
{
  return kind == T_OP_PUSHDOWN_TOPN_FILTER || kind == T_OP_RUNTIME_FILTER
      || kind == T_OP_LOCAL_DYNAMIC_FILTER;
}

bool references_outer_scope(const ObRawExpr *expr, const Columns &columns, int depth = 0)
{
  if (!expr || depth >= 128) throw std::runtime_error("Invalid Substrait expression depth");
  if (is_optimizer_filter(expr->get_expr_type()) ||
      std::find(columns.begin(), columns.end(), expr) != columns.end()) return false;
  if (expr->is_exec_param_expr())
    return references_outer_scope(static_cast<const ObExecParamRawExpr *>(expr)->get_ref_expr(),
                                  columns, depth + 1);
  if (expr->is_column_ref_expr() || expr->is_aggr_expr()) return true;
  for (int64_t i = 0; i < expr->get_param_count(); ++i)
    if (references_outer_scope(expr->get_param_expr(i), columns, depth + 1)) return true;
  return false;
}

bool null_on_empty_aggregate(const ObRawExpr *expr)
{
  switch (expr->get_expr_type()) {
    case T_FUN_SUM: case T_FUN_MIN: case T_FUN_MAX: case T_FUN_AVG: return true;
    case T_FUN_SYS_CAST: return null_on_empty_aggregate(expr->get_param_expr(0));
    case T_OP_ADD: case T_OP_MINUS: case T_OP_MUL: case T_OP_DIV: case T_OP_AGG_DIV:
      for (int64_t i = 0; i < expr->get_param_count(); ++i)
        if (null_on_empty_aggregate(expr->get_param_expr(i))) return true;
      return false;
    default: return false;
  }
}

bool rejects_empty_aggregate(const ObRawExpr *expr)
{
  if (is_comparison(expr->get_expr_type()) && expr->get_expr_type() != T_OP_NSEQ) {
    for (int64_t i = 0; i < expr->get_param_count(); ++i)
      if (null_on_empty_aggregate(expr->get_param_expr(i))) return true;
  } else if (expr->get_expr_type() == T_OP_AND) {
    for (int64_t i = 0; i < expr->get_param_count(); ++i)
      if (rejects_empty_aggregate(expr->get_param_expr(i))) return true;
  }
  return false;
}

void dependent_columns(const ObRawExpr *expr, const Columns &bound, const Columns &input,
                       Columns &extra)
{
  if (std::find(bound.begin(), bound.end(), expr) != bound.end() ||
      std::find(extra.begin(), extra.end(), expr) != extra.end()) return;
  if (std::find(input.begin(), input.end(), expr) != input.end()) {
    extra.push_back(expr);
    return;
  }
  for (int64_t i = 0; i < expr->get_param_count(); ++i)
    dependent_columns(expr->get_param_expr(i), bound, input, extra);
}

void select_field(Expression &out, size_t index)
{
  auto *ref = out.mutable_selection();
  ref->mutable_root_reference();
  ref->mutable_direct_reference()->mutable_struct_field()->set_field(index);
}

struct Relation {
  ::substrait::Rel node;
  Columns columns;
  Columns deferred_filters;
};

struct Scan {
  uint64_t table_id;
  int64_t table_version;
  std::vector<uint64_t> column_ids;
  bool has_snapshot_query;
};

std::string serialize(const ::substrait::Plan &plan)
{
  std::string bytes;
  if (plan.ByteSizeLong() > max_plan_bytes || !plan.SerializeToString(&bytes))
    throw std::length_error("Cannot serialize Substrait plan within 16 MiB");
  return bytes;
}

class PlanExporter {
public:
  explicit PlanExporter(std::string_view input_prefix) : input_prefix_(input_prefix) {}

  const SubstraitPlan *build(ObLogPlan &plan, ObIAllocator &allocator)
  {
    if (!plan.get_plan_root()) throw std::runtime_error("Empty Substrait plan");
    const bool ordered = plan.get_stmt() && !plan.get_stmt()->get_order_items().empty();
    auto root = relation(*plan.get_plan_root(), ordered, 0);
    if (!root.deferred_filters.empty())
      throw std::runtime_error("Substrait exporter could not resolve a correlated filter");
    if (scans_.empty() || root.columns.empty() || root.columns.size() > 1024)
      throw std::runtime_error("Invalid Substrait input or output width");

    auto *version = plan_.mutable_version();
    version->set_minor_number(78);
    version->set_producer("seekdb");
    auto *result = plan_.add_relations()->mutable_root();
    result->mutable_input()->Swap(&root.node);
    for (size_t i = 0; i < root.columns.size(); ++i)
      result->add_names("c" + std::to_string(i));

    const auto bytes = serialize(plan_);
    const auto *data = copy(allocator, bytes.data(), bytes.size());
    std::vector<SubstraitScan> scans;
    scans.reserve(scans_.size());
    for (const auto &scan : scans_) {
      const auto *ids = copy(allocator, scan.column_ids.data(), scan.column_ids.size());
      scans.push_back({scan.table_id, scan.table_version, ids, scan.column_ids.size(), scan.has_snapshot_query});
    }
    const auto *scan_metadata = copy(allocator, scans.data(), scans.size());
    auto *memory = allocator.alloc(sizeof(SubstraitPlan));
    if (!memory) throw std::bad_alloc();
    return new (memory) SubstraitPlan{data, bytes.size(), scan_metadata, scans.size(), needs_binding_};
  }

private:
  template <class T>
  const T *copy(ObIAllocator &allocator, const T *data, size_t size)
  {
    auto *out = static_cast<T *>(allocator.alloc(size * sizeof(T)));
    if (!out) throw std::bad_alloc();
    std::memcpy(out, data, size * sizeof(T));
    return out;
  }

  uint32_t function(std::string_view name, std::string_view family)
  {
    auto [anchor, added] = functions_.try_emplace(name, functions_.size() + 1);
    if (added) {
      auto [urn, new_urn] = urns_.try_emplace(family, urns_.size() + 1);
      if (new_urn) {
        auto *reference = plan_.add_extension_urns();
        reference->set_extension_urn_anchor(urn->second);
        reference->set_urn("extension:io.substrait:" + std::string(family));
      }
      auto *entry = plan_.add_extensions()->mutable_extension_function();
      entry->set_name(std::string(name));
      entry->set_function_anchor(anchor->second);
      entry->set_extension_urn_reference(urn->second);
    }
    return anchor->second;
  }

  Expression::ScalarFunction &call(Expression &out, std::string_view name, std::string_view family)
  {
    auto &scalar = *out.mutable_scalar_function();
    scalar.set_function_reference(function(name, family));
    return scalar;
  }

  Expression::ScalarFunction &boolean_call(Expression &out, std::string_view name, std::string_view family)
  {
    auto &scalar = call(out, name, family);
    scalar.mutable_output_type()->mutable_bool_()->set_nullability(nullable);
    return scalar;
  }

  void literal(Expression &out, const ObConstRawExpr &expr, const Type &type)
  {
    const auto &value = expr.get_value();
    if (value.is_unknown()) {
      const auto index = value.get_unknown();
      if (index < 0 || index > std::numeric_limits<uint32_t>::max())
        throw std::runtime_error("Invalid Substrait parameter index");
      auto *parameter = out.mutable_dynamic_parameter();
      parameter->set_parameter_reference(static_cast<uint32_t>(index));
      parameter->mutable_type()->CopyFrom(type);
      needs_binding_ = true;
    } else {
      set_literal(*out.mutable_literal(), value, type);
    }
  }

  void text_key(Expression &out, const ObRawExpr *expr, const Columns &columns, int depth)
  {
    if (!expr->get_result_type().is_string_type()) {
      expression(out, expr, columns, depth);
      return;
    }
    // SeekDB's utf8mb4_bin input columns use PAD SPACE semantics.
    auto &trim = call(out, "regexp_replace", "functions_string");
    trim.mutable_output_type()->mutable_string()->set_nullability(nullable);
    expression(*trim.add_arguments()->mutable_value(), expr, columns, depth);
    trim.add_arguments()->mutable_value()->mutable_literal()->set_string(" +$");
    trim.add_arguments()->mutable_value()->mutable_literal()->set_string("");
  }

  int exact_scale(const ObRawExpr &expr, const Columns &columns, int depth)
  {
    if (depth >= 128) throw std::runtime_error("Invalid Substrait decimal operand depth");
    const auto &type = expr.get_result_type();
    if (std::find(columns.begin(), columns.end(), &expr) == columns.end()) {
      if (expr.is_exec_param_expr())
        return exact_scale(*static_cast<const ObExecParamRawExpr &>(expr).get_ref_expr(),
                           columns, depth + 1);
      if (expr.get_expr_type() == T_FUN_SYS_CAST && type.get_precision() > 38) {
        const auto *child = expr.get_param_expr(0);
        if (widens_decimal(child->get_result_type(), type))
          return exact_scale(*child, columns, depth + 1);
      }
    }
    if (integer_width(type.get_type())) return 0;
    if (!is_decimal(type.get_type()))
      throw std::runtime_error("Substrait decimal division requires exact operands");
    return type.get_precision() > 0 ? type.get_scale() : -1;
  }

  void scalar(Expression &out, const ObRawExpr &expr, const Columns &columns, int depth,
              const Type *result_type = nullptr)
  {
    const auto kind = expr.get_expr_type();
    const auto fn = scalar_function(kind);
    auto *value = &out;
    const bool text_inequality = kind == T_OP_NE && expr.get_param_expr(0)->get_result_type().is_string_type();
    if (text_inequality)
      value = boolean_call(out, "not", "functions_boolean").add_arguments()->mutable_value();
    auto &scalar = call(*value, text_inequality ? "equal" : fn.name, fn.family);
    const bool comparison = is_comparison(kind);
    if (comparison || kind == T_OP_AND || kind == T_OP_OR || kind == T_OP_NOT ||
        kind == T_OP_IS || kind == T_OP_IS_NOT || kind == T_OP_LIKE) {
      scalar.mutable_output_type()->mutable_bool_()->set_nullability(nullable);
    } else if (result_type) {
      scalar.mutable_output_type()->CopyFrom(*result_type);
    } else {
      set_expression_type(*scalar.mutable_output_type(), expr);
    }

    int64_t first = 0;
    auto count = expr.get_param_count();
    if (kind == T_OP_IS || kind == T_OP_IS_NOT) {
      const auto *rhs = expr.get_param_expr(1);
      if (!rhs->is_const_raw_expr() || !static_cast<const ObConstRawExpr *>(rhs)->get_value().is_null())
        throw std::runtime_error("Substrait supports only IS NULL and IS NOT NULL");
      count = 1;
    } else if (kind == T_FUN_SYS_EXTRACT) {
      const auto *field = expr.get_param_expr(0);
      if (count != 2 || !field->is_const_raw_expr() ||
          signed_value(static_cast<const ObConstRawExpr *>(field)->get_value()) != DATE_UNIT_YEAR)
        throw std::runtime_error("Substrait EXTRACT supports YEAR");
      scalar.add_arguments()->set_enum_("YEAR");
      first = 1;
    }

    for (int64_t i = first; i < count; ++i) {
      auto &arg = *scalar.add_arguments()->mutable_value();
      if (comparison) text_key(arg, expr.get_param_expr(i), columns, depth + 1);
      else expression(arg, expr.get_param_expr(i), columns, depth + 1);
    }
    if (kind == T_OP_LIKE && count == 3) needs_binding_ = true;
    if (is_division(kind)) {
      if (count != 2 || !scalar.output_type().has_decimal())
        throw std::runtime_error("Substrait division requires a decimal result");
      for (int i = 0; i < 2; ++i)
        scalar.add_arguments()->mutable_value()->mutable_literal()->set_i32(
            exact_scale(*expr.get_param_expr(i), columns, depth + 1));
      needs_binding_ = true;
    }
  }

  void cast(Expression &out, const ObRawExpr &expr, const Columns &columns, int depth)
  {
    const auto *child = expr.get_param_expr(0);
    const auto &source = child->get_result_type();
    const auto &target = expr.get_result_type();
    const auto original_width = integer_width(source.get_type());
    const bool widening_integer = original_width && original_width <= integer_width(target.get_type());
    const bool metadata_widening = widens_decimal(source, target);
    const bool checked_quotient = is_division(child->get_expr_type()) && is_decimal(source.get_type()) &&
        is_decimal(target.get_type()) && source.get_scale() == target.get_scale();

    Type type;
    set_expression_type(type, expr);
    const int source_precision = std::min<int>(38, source.get_precision());
    const int target_precision = std::min<int>(38, target.get_precision());
    const bool widening_decimal = is_decimal(source.get_type()) && type.has_decimal() &&
        source_precision > 0 && target.get_scale() >= source.get_scale() &&
        target_precision - target.get_scale() >= source_precision - source.get_scale();
    if (child->is_const_raw_expr() &&
        ((original_width && type.has_decimal()) || (source.is_string_type() && type.has_date()))) {
      literal(out, *static_cast<const ObConstRawExpr *>(child), type);
      return;
    }
    if ((metadata_widening && target.get_precision() > 38) ||
        (source.is_string_type() && type.has_string()) ||
        ((source.get_type() == ObDateType || source.get_type() == ObMySQLDateType) && type.has_date())) {
      expression(out, child, columns, depth + 1);
      return;
    }
    if (!widening_integer && !widening_decimal && !checked_quotient && !(original_width && type.has_decimal()))
      throw std::runtime_error("Unsupported Substrait cast from " + std::to_string(source.get_type()) + ":" +
          std::to_string(source.get_precision()) + ":" + std::to_string(source.get_scale()) + " to " +
          std::to_string(target.get_type()) + ":" + std::to_string(target.get_precision()) + ":" +
          std::to_string(target.get_scale()));
    auto *cast = out.mutable_cast();
    // Check the quotient at the destination precision before restoring its scale.
    if (checked_quotient && !widening_decimal)
      scalar(*cast->mutable_input(), *child, columns, depth + 1, &type);
    else
      expression(*cast->mutable_input(), child, columns, depth + 1);
    cast->mutable_type()->Swap(&type);
    cast->set_failure_behavior(Expression::Cast::FAILURE_BEHAVIOR_THROW_EXCEPTION);
  }

  void expression(Expression &out, const ObRawExpr *expr, const Columns &columns, int depth = 0)
  {
    if (!expr || depth >= 128) throw std::runtime_error("Invalid Substrait expression depth");
    const auto field = std::find(columns.begin(), columns.end(), expr);
    if (field != columns.end()) {
      select_field(out, field - columns.begin());
      return;
    }

    const auto kind = expr->get_expr_type();
    // These optimizer filters prune candidates. The exported logical predicates
    // still decide which rows qualify.
    if (is_optimizer_filter(kind)) {
      out.mutable_literal()->set_boolean(true);
    } else if (expr->is_exec_param_expr()) {
      expression(out, static_cast<const ObExecParamRawExpr *>(expr)->get_ref_expr(), columns, depth + 1);
    } else if (expr->is_const_raw_expr()) {
      Type type;
      set_expression_type(type, *expr);
      literal(out, *static_cast<const ObConstRawExpr *>(expr), type);
    } else if (expr->is_column_ref_expr() || expr->is_aggr_expr() || expr->is_param_expr()) {
      throw std::runtime_error("Unbound Substrait expression " + std::to_string(kind));
    } else if (expr->is_case_op_expr()) {
      const auto &source = *static_cast<const ObCaseOpRawExpr *>(expr);
      auto *conditional = out.mutable_if_then();
      for (int64_t i = 0; i < source.get_when_expr_size(); ++i) {
        auto *branch = conditional->add_ifs();
        if (const auto *key = source.get_arg_param_expr()) {
          auto &equal = boolean_call(*branch->mutable_if_(), "equal", "functions_comparison");
          text_key(*equal.add_arguments()->mutable_value(), key, columns, depth + 1);
          text_key(*equal.add_arguments()->mutable_value(), source.get_when_param_expr(i), columns, depth + 1);
        } else {
          expression(*branch->mutable_if_(), source.get_when_param_expr(i), columns, depth + 1);
        }
        expression(*branch->mutable_then(), source.get_then_param_expr(i), columns, depth + 1);
      }
      if (const auto *fallback = source.get_default_param_expr())
        expression(*conditional->mutable_else_(), fallback, columns, depth + 1);
      else
        set_expression_type(*conditional->mutable_else_()->mutable_literal()->mutable_null(), *expr);
    } else if (kind == T_OP_IN || kind == T_OP_NOT_IN) {
      const auto *row = expr->get_param_expr(1);
      if (row->get_expr_type() != T_OP_ROW)
        throw std::runtime_error("Substrait IN requires a scalar list");
      auto *target = &out;
      if (kind == T_OP_NOT_IN)
        target = boolean_call(out, "not", "functions_boolean").add_arguments()->mutable_value();
      auto *list = target->mutable_singular_or_list();
      text_key(*list->mutable_value(), expr->get_param_expr(0), columns, depth + 1);
      for (int64_t i = 0; i < row->get_param_count(); ++i)
        text_key(*list->add_options(), row->get_param_expr(i), columns, depth + 1);
    } else if (kind == T_FUN_SYS_CAST) {
      cast(out, *expr, columns, depth);
    } else {
      scalar(out, *expr, columns, depth);
    }
  }

  void filter(Relation &input, const ObIArray<ObRawExpr *> &conditions)
  {
    for (int64_t i = 0; i < conditions.count(); ++i) {
      const auto *condition = conditions.at(i);
      if (references_outer_scope(condition, input.columns)) {
        input.deferred_filters.push_back(condition);
        continue;
      }
      ::substrait::Rel node;
      auto *filter = node.mutable_filter();
      expression(*filter->mutable_condition(), condition, input.columns);
      filter->mutable_input()->Swap(&input.node);
      input.node.Swap(&node);
    }
  }

  void project(Relation &input, const ObIArray<ObRawExpr *> &output, const TableItem *derived = nullptr)
  {
    if (output.empty() && !derived) return;
    ::substrait::Rel node;
    auto *project = node.mutable_project();
    auto *emit = project->mutable_common()->mutable_emit();
    Columns columns;
    for (int64_t i = 0; i < output.count(); ++i) {
      const auto *expr = output.at(i);
      const auto *value = expr;
      if (derived) {
        if (!expr->is_column_ref_expr()) throw std::runtime_error("Invalid Substrait derived column");
        const auto index = static_cast<const ObColumnRefRawExpr *>(expr)->get_column_id() - OB_APP_MIN_COLUMN_ID;
        if (index >= derived->ref_query_->get_select_item_size())
          throw std::runtime_error("Substrait derived ordinal out of range");
        value = derived->ref_query_->get_select_item(index).expr_;
      }
      expression(*project->add_expressions(), value, input.columns);
      emit->add_output_mapping(input.columns.size() + i);
      columns.push_back(expr);
    }
    // Keep the scan keys until the enclosing join can bind its outer references.
    if (!input.deferred_filters.empty()) {
      for (size_t i = 0; i < input.columns.size(); ++i) {
        const auto *column = input.columns[i];
        if (std::find(columns.begin(), columns.end(), column) == columns.end()) {
          emit->add_output_mapping(i);
          columns.push_back(column);
        }
      }
    }
    project->mutable_input()->Swap(&input.node);
    input.node.Swap(&node);
    input.columns = std::move(columns);
  }

  template <class Function>
  void init_measure(Function &measure, std::string_view name, std::string_view family,
                    const ObRawExpr &expr, bool distinct = false)
  {
    measure.set_phase(::substrait::AGGREGATION_PHASE_INITIAL_TO_RESULT);
    measure.set_invocation(distinct ? ::substrait::AggregateFunction::AGGREGATION_INVOCATION_DISTINCT
                                    : ::substrait::AggregateFunction::AGGREGATION_INVOCATION_ALL);
    measure.set_function_reference(function(name, family));
    set_expression_type(*measure.mutable_output_type(), expr);
    if (measure.output_type().kind_case() == Type::KIND_NOT_SET)
      throw std::runtime_error("Unsupported unqualified Substrait aggregate type");
  }

  template <class Function>
  void measure(Function &out, const ObAggFunRawExpr &agg, const Columns &columns)
  {
    const auto generic = "functions_aggregate_generic";
    const auto arithmetic = "functions_arithmetic";
    const bool distinct = agg.is_param_distinct();
    switch (agg.get_expr_type()) {
      case T_FUN_COUNT: init_measure(out, "count", generic, agg, distinct); break;
      case T_FUN_SUM: case T_FUN_COUNT_SUM: init_measure(out, "sum", arithmetic, agg, distinct); break;
      case T_FUN_AVG: init_measure(out, "avg", arithmetic, agg, distinct); break;
      case T_FUN_MIN: init_measure(out, "min", generic, agg, distinct); break;
      case T_FUN_MAX: init_measure(out, "max", generic, agg, distinct); break;
      default: throw std::runtime_error("Unsupported Substrait aggregate " + std::to_string(agg.get_expr_type()));
    }
    for (int64_t j = 0; j < agg.get_real_param_count(); ++j) {
      const auto *arg = agg.get_real_param_exprs().at(j);
      auto &value = *out.add_arguments()->mutable_value();
      if (distinct) text_key(value, arg, columns, 0);
      else expression(value, arg, columns);
    }
  }

  template <class Groups, class Aggregates>
  void aggregate(Relation &input, const Groups &groups, const Aggregates &aggs,
                 const Columns &dependent = {})
  {
    if (!input.deferred_filters.empty())
      throw std::runtime_error("Substrait exporter does not move correlated filters across this aggregation");
    ::substrait::Rel node;
    auto *aggregate = node.mutable_aggregate();
    auto *grouping = aggregate->add_groupings();
    Columns columns;
    std::vector<int64_t> text_keys;
    for (int64_t i = 0; i < groups.count(); ++i) {
      const auto *key = groups.at(i);
      if (key->get_result_type().is_string_type()) text_keys.push_back(i);
      text_key(*aggregate->add_grouping_expressions(), key, input.columns, 0);
      grouping->add_expression_references(i);
      columns.push_back(key);
    }
    for (int64_t i = 0; i < aggs.count(); ++i) {
      const auto &agg = *static_cast<const ObAggFunRawExpr *>(aggs.at(i));
      measure(*aggregate->add_measures()->mutable_measure(), agg, input.columns);
      columns.push_back(&agg);
    }
    for (const auto *column : dependent) {
      auto &representative = *aggregate->add_measures()->mutable_measure();
      init_measure(representative, "min", "functions_aggregate_generic", *column);
      expression(*representative.add_arguments()->mutable_value(), column, input.columns);
      columns.push_back(column);
    }
    // Group comparisons use padded-string semantics. Keep an original value for SELECT.
    for (auto key : text_keys) {
      const auto *expr = groups.at(key);
      auto &representative = *aggregate->add_measures()->mutable_measure();
      init_measure(representative, "min", "functions_aggregate_generic", *expr);
      expression(*representative.add_arguments()->mutable_value(), expr, input.columns);
    }
    aggregate->mutable_input()->Swap(&input.node);
    input.node.Swap(&node);
    input.columns = std::move(columns);
    if (!text_keys.empty()) {
      auto *project = node.mutable_project();
      project->mutable_input()->Swap(&input.node);
      auto *emit = project->mutable_common()->mutable_emit();
      for (size_t i = 0; i < input.columns.size(); ++i) emit->add_output_mapping(i);
      for (size_t i = 0; i < text_keys.size(); ++i)
        emit->set_output_mapping(text_keys[i], input.columns.size() + i);
      input.node.Swap(&node);
    }
  }

  void group_by(Relation &input, ObLogGroupBy &group)
  {
    if (group.has_rollup() || group.is_push_down() || group.is_three_stage_aggr())
      throw std::runtime_error("Substrait export: rollup/partial aggregation needs normalization");
    ObSEArray<ObRawExpr *, 8> groups;
    if (groups.assign(group.get_group_by_exprs()) != OB_SUCCESS) throw std::bad_alloc();
    auto pending = std::move(input.deferred_filters);
    input.deferred_filters.clear();
    if (!pending.empty()) {
      bool safe_empty = !groups.empty();
      for (int64_t i = 0; i < group.get_filter_exprs().count(); ++i)
        safe_empty |= rejects_empty_aggregate(group.get_filter_exprs().at(i));
      if (!safe_empty)
        throw std::runtime_error("Substrait correlated scalar aggregate requires empty-row restoration");
      for (const auto *condition : pending) {
        if (condition->get_expr_type() != T_OP_EQ || condition->get_param_count() != 2)
          throw std::runtime_error("Substrait correlated aggregation requires equality keys");
        auto *left = condition->get_param_expr(0);
        auto *right = condition->get_param_expr(1);
        const bool left_outer = references_outer_scope(left, input.columns);
        if (left_outer == references_outer_scope(right, input.columns))
          throw std::runtime_error("Invalid Substrait aggregate correlation key");
        auto *key = left_outer ? right : left;
        bool grouped = false;
        for (int64_t i = 0; i < groups.count(); ++i) grouped |= groups.at(i) == key;
        if (!grouped && groups.push_back(const_cast<ObRawExpr *>(key)) != OB_SUCCESS)
          throw std::bad_alloc();
      }
    }
    Columns bound, dependent;
    for (int64_t i = 0; i < groups.count(); ++i) bound.push_back(groups.at(i));
    for (int64_t i = 0; i < group.get_aggr_funcs().count(); ++i) bound.push_back(group.get_aggr_funcs().at(i));
    for (const auto *list : {&group.get_output_exprs(), &group.get_filter_exprs(), &group.get_startup_exprs()})
      for (int64_t i = 0; i < list->count(); ++i)
        dependent_columns(list->at(i), bound, input.columns, dependent);
    aggregate(input, groups, group.get_aggr_funcs(), dependent);
    input.deferred_filters = std::move(pending);
  }

  void window(Relation &input, ObLogWindowFunction &op)
  {
    if (!input.deferred_filters.empty())
      throw std::runtime_error("Substrait exporter does not move correlated filters across a window");
    for (int64_t i = 0; i < op.get_window_exprs().count(); ++i) {
      const auto *expr = op.get_window_exprs().at(i);
      if (!expr->get_agg_expr() || !expr->get_order_items().empty() ||
          expr->upper_.type_ != BOUND_UNBOUNDED || expr->lower_.type_ != BOUND_UNBOUNDED ||
          !expr->upper_.is_preceding_ || expr->lower_.is_preceding_)
        throw std::runtime_error("Substrait export requires a full-partition aggregate window");
      ::substrait::Rel node;
      auto *window = node.mutable_window();
      for (int64_t j = 0; j < expr->get_partition_exprs().count(); ++j)
        text_key(*window->add_partition_expressions(), expr->get_partition_exprs().at(j), input.columns, 0);
      auto *aggregate = window->add_window_functions();
      measure(*aggregate, *expr->get_agg_expr(), input.columns);
      aggregate->mutable_lower_bound()->mutable_unbounded();
      aggregate->mutable_upper_bound()->mutable_unbounded();
      window->mutable_input()->Swap(&input.node);
      input.node.Swap(&node);
      input.columns.push_back(expr);
    }
  }

  void add_read_column(::substrait::NamedStruct &schema, const ObColumnSchemaV2 &column,
                       Scan &scan)
  {
    auto &ids = scan.column_ids;
    if (column.is_hidden() || column.is_generated_column() || ids.size() == 64 ||
        std::find(ids.begin(), ids.end(), column.get_column_id()) != ids.end())
      throw std::runtime_error("Invalid Substrait scan column");
    const auto name = column.get_column_name_str();
    schema.add_names(name.ptr(), name.length());
    const auto accuracy = column.get_accuracy();
    auto *type = schema.mutable_struct_()->add_types();
    set_type(*type, column.get_data_type(), accuracy.get_precision(), accuracy.get_scale());
    if (type->kind_case() == Type::KIND_NOT_SET)
      throw std::runtime_error("Substrait scan requires a concrete column type");
    ids.push_back(column.get_column_id());
  }

  Relation read(ObLogTableScan &scan)
  {
    if (scans_.size() == max_substrait_scans)
      throw std::runtime_error("Substrait export supports at most 64 scans");
    auto *guard = scan.get_plan()->get_optimizer_context().get_sql_schema_guard();
    const ObTableSchema *table = nullptr;
    if (!guard || guard->get_table_schema(scan.get_ref_table_id(), table) != OB_SUCCESS || !table)
      throw std::runtime_error("Cannot resolve Substrait input table");
    const auto id = scans_.size();
    const auto *item = scan.get_plan()->get_stmt()->get_table_item_by_id(scan.get_table_id());
    const bool has_snapshot_query = item && item->snapshot_query_type_ != TableItem::NOT_USING;
    auto &metadata = scans_.emplace_back(
        Scan{table->get_table_id(), table->get_schema_version(), {}, has_snapshot_query});

    Relation input;
    const bool storage_aggregate = !scan.get_pushdown_aggr_exprs().empty();
    for (int64_t i = 0; i < scan.get_access_exprs().count(); ++i) {
      const auto *expr = scan.get_access_exprs().at(i);
      if ((storage_aggregate && expr->is_aggr_expr()) || expr->get_expr_type() == T_PSEUDO_GROUP_ID) continue;
      if (!expr->is_column_ref_expr())
        throw std::runtime_error("Non-column Substrait scan access");
      input.columns.push_back(expr);
    }
    for (int64_t i = 0; i < scan.get_range_conditions().count(); ++i)
      include_range_columns(scan.get_range_conditions().at(i), scan.get_table_id(), input.columns);

    auto *read = input.node.mutable_read();
    const auto table_name = table->get_table_name_str();
    const auto name = input_prefix_.empty()
        ? std::string(table_name.ptr(), table_name.length())
        : std::string(input_prefix_) + std::to_string(id);
    read->mutable_named_table()->add_names(name);
    auto *schema = read->mutable_base_schema();
    schema->mutable_struct_()->set_nullability(Type::NULLABILITY_REQUIRED);
    for (const auto *expr : input.columns) {
      const auto id = static_cast<const ObColumnRefRawExpr *>(expr)->get_column_id();
      const auto *column = table->get_column_schema(id);
      if (!column) throw std::runtime_error("Missing Substrait scan column");
      add_read_column(*schema, *column, metadata);
    }
    if (input.columns.empty()) {
      // Keep one physical column to carry cardinality for COUNT(*).
      auto column = table->column_begin();
      while (column != table->column_end() && (*column)->is_hidden()) ++column;
      if (column == table->column_end()) throw std::runtime_error("No Substrait scan column");
      add_read_column(*schema, **column, metadata);
      input.columns.push_back(nullptr);
    }
    filter(input, scan.get_range_conditions());
    filter(input, scan.get_startup_exprs());
    filter(input, scan.get_filter_exprs());
    if (storage_aggregate)
      aggregate(input, scan.get_pushdown_groupby_columns(), scan.get_pushdown_aggr_exprs());
    return input;
  }

  void join_condition(Expression &out, const Columns &conditions, const Columns &columns)
  {
    if (conditions.empty()) {
      out.mutable_literal()->set_boolean(true);
    } else if (conditions.size() == 1) {
      expression(out, conditions.front(), columns);
    } else {
      auto *call = out.mutable_scalar_function();
      call->set_function_reference(function("and", "functions_boolean"));
      call->mutable_output_type()->mutable_bool_()->set_nullability(nullable);
      for (const auto *condition : conditions)
        expression(*call->add_arguments()->mutable_value(), condition, columns);
    }
  }

  Relation join(ObLogJoin &op, int depth)
  {
    if (op.get_num_of_child() != 2) throw std::runtime_error("Invalid Substrait join inputs");
    const auto kind = op.get_join_type();
    Join::JoinType type;
    switch (kind) {
      case INNER_JOIN: type = Join::JOIN_TYPE_INNER; break;
      case LEFT_OUTER_JOIN: type = Join::JOIN_TYPE_LEFT; break;
      case RIGHT_OUTER_JOIN: type = Join::JOIN_TYPE_RIGHT; break;
      case FULL_OUTER_JOIN: type = Join::JOIN_TYPE_OUTER; break;
      case LEFT_SEMI_JOIN: type = Join::JOIN_TYPE_LEFT_SEMI; break;
      case RIGHT_SEMI_JOIN: type = Join::JOIN_TYPE_RIGHT_SEMI; break;
      case LEFT_ANTI_JOIN: case RIGHT_ANTI_JOIN: type = Join::JOIN_TYPE_LEFT; break;
      default: throw std::runtime_error("Unsupported Substrait join type");
    }
    const bool anti = kind == LEFT_ANTI_JOIN || kind == RIGHT_ANTI_JOIN;
    if (anti && (!op.get_join_path() || op.get_join_path()->is_naaj_))
      throw std::runtime_error("Substrait exporter requires ordinary anti joins");
    const bool swap_inputs = kind == RIGHT_ANTI_JOIN;
    auto left = relation(*op.get_child(swap_inputs ? 1 : 0), false, depth + 1);
    auto right = relation(*op.get_child(swap_inputs ? 0 : 1), false, depth + 1);
    if ((!left.deferred_filters.empty() && type != Join::JOIN_TYPE_INNER &&
         type != Join::JOIN_TYPE_RIGHT && type != Join::JOIN_TYPE_RIGHT_SEMI) ||
        (!right.deferred_filters.empty() && type != Join::JOIN_TYPE_INNER &&
         type != Join::JOIN_TYPE_LEFT && type != Join::JOIN_TYPE_LEFT_SEMI))
      throw std::runtime_error("Substrait exporter cannot move a filter from a preserved join input");

    Relation result;
    result.columns = left.columns;
    result.columns.insert(result.columns.end(), right.columns.begin(), right.columns.end());
    Columns conditions;
    for (const auto *list : {&op.get_equal_join_conditions(), &op.get_other_join_conditions()}) {
      for (int64_t i = 0; i < list->count(); ++i) conditions.push_back(list->at(i));
    }
    for (const auto *pending : {&left.deferred_filters, &right.deferred_filters}) {
      for (const auto *condition : *pending) {
        if (!references_outer_scope(condition, result.columns)) {
          conditions.push_back(condition);
        } else if (type == Join::JOIN_TYPE_INNER) {
          result.deferred_filters.push_back(condition);
        } else {
          throw std::runtime_error("Unresolved Substrait correlation in outer or semi join");
        }
      }
    }
    if (type == Join::JOIN_TYPE_INNER && conditions.empty()) {
      auto *cross = result.node.mutable_cross();
      cross->mutable_left()->Swap(&left.node);
      cross->mutable_right()->Swap(&right.node);
      return result;
    }

    auto *node = &result.node;
    if (anti) {
      // A right-side marker identifies unmatched rows even for nullable keys.
      ::substrait::Rel marked;
      auto *project = marked.mutable_project();
      project->mutable_input()->Swap(&right.node);
      project->add_expressions()->mutable_literal()->set_boolean(true);
      right.node.Swap(&marked);
      project = result.node.mutable_project();
      auto *filter = project->mutable_input()->mutable_filter();
      auto *missing = filter->mutable_condition()->mutable_scalar_function();
      missing->set_function_reference(function("is_null", "functions_comparison"));
      missing->mutable_output_type()->mutable_bool_()->set_nullability(nullable);
      select_field(*missing->add_arguments()->mutable_value(), result.columns.size());
      auto *emit = project->mutable_common()->mutable_emit();
      for (size_t i = 0; i < left.columns.size(); ++i) emit->add_output_mapping(i);
      node = filter->mutable_input();
    }
    auto *join = node->mutable_join();
    join->set_type(type);
    join_condition(*join->mutable_expression(), conditions, result.columns);
    join->mutable_left()->Swap(&left.node);
    join->mutable_right()->Swap(&right.node);
    if (anti || type == Join::JOIN_TYPE_LEFT_SEMI) result.columns = std::move(left.columns);
    if (type == Join::JOIN_TYPE_RIGHT_SEMI) result.columns = std::move(right.columns);
    return result;
  }

  void sort(Relation &input, const ObIArray<OrderItem> &keys)
  {
    if (keys.empty()) return;
    ::substrait::Rel node;
    auto *sort = node.mutable_sort();
    using Sort = ::substrait::SortField;
    for (int64_t i = 0; i < keys.count(); ++i) {
      const auto &key = keys.at(i);
      if (references_outer_scope(key.expr_, input.columns))
        throw std::runtime_error("Unresolved Substrait sort key");
      auto *field = sort->add_sorts();
      switch (key.order_type_) {
        case NULLS_FIRST_ASC: field->set_direction(Sort::SORT_DIRECTION_ASC_NULLS_FIRST); break;
        case NULLS_LAST_ASC: field->set_direction(Sort::SORT_DIRECTION_ASC_NULLS_LAST); break;
        case NULLS_FIRST_DESC: field->set_direction(Sort::SORT_DIRECTION_DESC_NULLS_FIRST); break;
        case NULLS_LAST_DESC: field->set_direction(Sort::SORT_DIRECTION_DESC_NULLS_LAST); break;
        default: throw std::runtime_error("Unsupported Substrait sort direction");
      }
      text_key(*field->mutable_expr(), key.expr_, input.columns, 0);
    }
    sort->mutable_input()->Swap(&input.node);
    input.node.Swap(&node);
  }

  void fetch(Relation &input, const ObRawExpr *count, const ObRawExpr *offset)
  {
    if (!count && !offset) return;
    if (!input.deferred_filters.empty())
      throw std::runtime_error("Substrait correlated LIMIT requires per-key evaluation");
    ::substrait::Rel node;
    auto *fetch = node.mutable_fetch();
    if (count) expression(*fetch->mutable_count_expr(), count, {});
    else fetch->set_count(-1);
    if (offset) expression(*fetch->mutable_offset_expr(), offset, {});
    fetch->mutable_input()->Swap(&input.node);
    input.node.Swap(&node);
    needs_binding_ = true;
  }

  Relation temp_table(ObLogTempTableAccess &access, int depth)
  {
    ObLogicalOperator *producer = nullptr;
    if (access.get_temp_table_plan(producer) != OB_SUCCESS || !producer)
      throw std::runtime_error("Missing Substrait CTE producer");
    if (std::find(active_ctes_.begin(), active_ctes_.end(), producer) != active_ctes_.end())
      throw std::runtime_error("Substrait export does not support recursive CTEs");
    active_ctes_.push_back(producer);
    const auto *stmt = producer->get_plan()->get_stmt();
    auto result = relation(*producer, stmt && !stmt->get_order_items().empty(), depth + 1);
    active_ctes_.pop_back();
    if (!result.deferred_filters.empty())
      throw std::runtime_error("Substrait export does not support correlated CTEs");
    const auto *table = access.get_plan()->get_stmt()->get_table_item_by_id(access.get_table_id());
    if (!table || !table->ref_query_) throw std::runtime_error("Missing Substrait CTE schema");
    project(result, access.get_access_exprs(), table);
    return result;
  }

  Relation relation(ObLogicalOperator &op, bool ordered, int depth)
  {
    if (depth >= 128) throw std::runtime_error("Substrait export: relation depth exceeds 128");
    using namespace log_op_def;
    const auto kind = op.get_type();
    Relation input;
    switch (kind) {
      case LOG_TABLE_SCAN:
        input = read(static_cast<ObLogTableScan &>(op));
        break;
      case LOG_JOIN:
        input = join(static_cast<ObLogJoin &>(op), depth);
        break;
      case LOG_TEMP_TABLE_ACCESS:
        input = temp_table(static_cast<ObLogTempTableAccess &>(op), depth);
        break;
      case LOG_TEMP_TABLE_TRANSFORMATION:
        if (op.get_num_of_child() < 1) throw std::runtime_error("Substrait export: empty CTE");
        input = relation(*op.get_child(op.get_num_of_child() - 1), ordered, depth + 1);
        break;
      case LOG_GROUP_BY:
      case LOG_DISTINCT:
      case LOG_SORT:
      case LOG_LIMIT:
      case LOG_SUBPLAN_SCAN:
      case LOG_TEMP_TABLE_INSERT:
      case LOG_WINDOW_FUNCTION:
      case LOG_EXCHANGE:
      case LOG_MATERIAL:
      case LOG_GRANULE_ITERATOR: {
        if (op.get_num_of_child() != 1) throw std::runtime_error("Substrait export: missing unary input");
        auto *child = op.get_child(0);
        if (kind == LOG_WINDOW_FUNCTION && child->get_type() == LOG_SORT) {
          auto &order = static_cast<ObLogSort &>(*child);
          if (!order.get_topn_expr() && !order.is_fetch_with_ties() &&
              order.get_filter_exprs().empty() && order.get_startup_exprs().empty())
            child = order.get_child(0);
        }
        input = relation(*child, kind == LOG_LIMIT ||
            (ordered && kind != LOG_GROUP_BY && kind != LOG_SORT && kind != LOG_WINDOW_FUNCTION),
            depth + 1);
        break;
      }
      default:
        throw std::runtime_error("Substrait export: unsupported operator " + std::string(op.get_name()));
    }

    if (kind == LOG_GROUP_BY) {
      group_by(input, static_cast<ObLogGroupBy &>(op));
    } else if (kind == LOG_DISTINCT) {
      auto &distinct = static_cast<ObLogDistinct &>(op);
      ObSEArray<ObAggFunRawExpr *, 1> measures;
      aggregate(input, distinct.get_distinct_exprs(), measures);
    } else if (kind == LOG_SORT) {
      auto &order = static_cast<ObLogSort &>(op);
      if (order.get_topk_limit_expr() || order.get_topk_offset_expr() ||
          order.get_part_cnt() || order.is_fetch_with_ties())
        throw std::runtime_error("Unsupported Substrait partition sort or WITH TIES");
      // Join inputs may be sorted only for SeekDB's merge join strategy.
      if (ordered || order.get_topn_expr()) sort(input, order.get_sort_keys());
      fetch(input, order.get_topn_expr(), nullptr);
    } else if (kind == LOG_LIMIT) {
      auto &limit = static_cast<ObLogLimit &>(op);
      if (limit.get_percent_expr() || !limit.get_ties_ordering().empty())
        throw std::runtime_error("Unsupported Substrait percent or WITH TIES limit");
      fetch(input, limit.get_limit_expr(), limit.get_offset_expr());
    } else if (kind == LOG_WINDOW_FUNCTION) {
      window(input, static_cast<ObLogWindowFunction &>(op));
    } else if (kind == LOG_SUBPLAN_SCAN) {
      auto &scan = static_cast<ObLogSubPlanScan &>(op);
      const auto *table = op.get_plan()->get_stmt()->get_table_item_by_id(scan.get_subquery_id());
      if (!table || !table->ref_query_) throw std::runtime_error("Substrait export: missing derived table schema");
      project(input, scan.get_access_exprs(), table);
    }

    if (kind != LOG_TABLE_SCAN) {
      filter(input, op.get_startup_exprs());
      filter(input, op.get_filter_exprs());
    }
    // seekdb may satisfy ORDER BY through an index or an aggregate. The Arrow
    // and GPU paths do not carry that ordering guarantee.
    if (ordered && (kind == LOG_TABLE_SCAN || kind == LOG_GROUP_BY || kind == LOG_JOIN))
      sort(input, op.get_op_ordering());
    if (kind == LOG_TABLE_SCAN) {
      auto &scan = static_cast<ObLogTableScan &>(op);
      fetch(input, scan.get_limit_expr(), scan.get_offset_expr());
    }
    project(input, op.get_output_exprs());
    return input;
  }

  const std::string_view input_prefix_;
  ::substrait::Plan plan_;
  std::map<std::string_view, uint32_t> functions_;
  std::map<std::string_view, uint32_t> urns_;
  std::vector<Scan> scans_;
  std::vector<const ObLogicalOperator *> active_ctes_;
  bool needs_binding_ = false;
};

struct BoundFunctions {
  uint32_t add = 0;
  uint32_t subtract = 0;
  uint32_t like = 0;
  uint32_t divide = 0;
};

BoundFunctions bound_functions(const ::substrait::Plan &plan)
{
  BoundFunctions functions;
  for (const auto &entry : plan.extensions()) {
    if (!entry.has_extension_function()) continue;
    const auto &fn = entry.extension_function();
    if (fn.name() == "add") functions.add = fn.function_anchor();
    else if (fn.name() == "subtract") functions.subtract = fn.function_anchor();
    else if (fn.name() == "like") functions.like = fn.function_anchor();
    else if (fn.name() == "sirius_decimal_divide") functions.divide = fn.function_anchor();
  }
  return functions;
}

int64_t fetch_bound(const Expression &expr, const BoundFunctions &functions, int depth = 0)
{
  if (depth >= 128) throw std::runtime_error("Invalid Substrait FETCH depth");
  int64_t value = 0;
  if (expr.has_literal()) {
    const auto &literal = expr.literal();
    switch (literal.literal_type_case()) {
      case Expression::Literal::kI8: value = literal.i8(); break;
      case Expression::Literal::kI16: value = literal.i16(); break;
      case Expression::Literal::kI32: value = literal.i32(); break;
      case Expression::Literal::kI64: value = literal.i64(); break;
      default: throw std::runtime_error("Substrait FETCH requires an integer bound");
    }
  } else if (expr.has_scalar_function() && expr.scalar_function().arguments_size() == 2) {
    const auto &fn = expr.scalar_function();
    const auto left = fetch_bound(fn.arguments(0).value(), functions, depth + 1);
    const auto right = fetch_bound(fn.arguments(1).value(), functions, depth + 1);
    bool overflow;
    if (fn.function_reference() == functions.add)
      overflow = __builtin_add_overflow(left, right, &value);
    else if (fn.function_reference() == functions.subtract)
      overflow = __builtin_sub_overflow(left, right, &value);
    else
      throw std::runtime_error("Substrait FETCH requires an integer bound");
    if (overflow) throw std::runtime_error("Substrait FETCH bound overflow");
  } else {
    throw std::runtime_error("Substrait FETCH requires an integer bound");
  }
  if (value < 0) throw std::runtime_error("Substrait FETCH requires a nonnegative bound");
  return value;
}

void bind_division(Expression::ScalarFunction &fn)
{
  if (fn.arguments_size() != 4 || !fn.output_type().has_decimal())
    throw std::runtime_error("Invalid Substrait decimal division");
  int scales[2];
  for (int i = 0; i < 2; ++i) {
    auto scale = fn.arguments(i + 2).value().literal().i32();
    if (scale < 0) {
      const auto &operand = fn.arguments(i).value();
      if (!operand.has_literal() || !operand.literal().has_decimal())
        throw std::runtime_error("Substrait decimal division requires exact operands");
      scale = operand.literal().decimal().scale();
    }
    scales[i] = scale;
  }
  fn.mutable_arguments()->DeleteSubrange(2, 2);
  const int scale = fn.output_type().decimal().scale();
  const int power = std::max(scales[0], scale + scales[1]);
  // The connector divides scaled integers, rounds ties away from zero, and restores the scale.
  for (const int exponent : {scales[0], scales[1], power - scales[0], power - scale - scales[1], -scale}) {
    if (exponent < -37 || exponent > 37)
      throw std::runtime_error("Substrait division scale exceeds the Decimal128 envelope");
    const int literal_scale = std::max(0, -exponent);
    const auto text = exponent < 0 ? "0." + std::string(literal_scale - 1, '0') + "1"
                                   : "1" + std::string(exponent, '0');
    set_decimal_literal(*fn.add_arguments()->mutable_value()->mutable_literal(),
                        text, std::abs(exponent) + 1, literal_scale);
  }
  set_decimal_literal(*fn.add_arguments()->mutable_value()->mutable_literal(),
                      "0", fn.output_type().decimal().precision(), 0);
}

void bind_like(Expression::ScalarFunction &fn)
{
  const auto &pattern = fn.arguments(1).value().literal();
  const auto &escape = fn.arguments(2).value().literal();
  if (!pattern.has_string() || !escape.has_string() ||
      (!escape.string().empty() && pattern.string().find(escape.string()) != std::string::npos))
    throw std::runtime_error("Substrait GPU LIKE requires a bound, unescaped pattern");
  fn.mutable_arguments()->RemoveLast();
}

void bind_parameters(google::protobuf::Message &message, const ParamStore &parameters,
                     const BoundFunctions &functions)
{
  if (message.GetDescriptor() == Expression::descriptor()) {
    auto &expr = static_cast<Expression &>(message);
    if (expr.has_dynamic_parameter()) {
      const auto &parameter = expr.dynamic_parameter();
      if (parameter.parameter_reference() >= parameters.count())
        throw std::runtime_error("Unbound Substrait parameter");
      Expression::Literal literal;
      set_literal(literal, parameters.at(parameter.parameter_reference()), parameter.type());
      expr.mutable_literal()->Swap(&literal);
      return;
    }
  }
  const auto *reflection = message.GetReflection();
  std::vector<const google::protobuf::FieldDescriptor *> fields;
  reflection->ListFields(message, &fields);
  for (const auto *field : fields) {
    if (field->cpp_type() != google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE) continue;
    if (field->is_repeated()) {
      for (int i = 0; i < reflection->FieldSize(message, field); ++i)
        bind_parameters(*reflection->MutableRepeatedMessage(&message, field, i), parameters, functions);
    } else {
      bind_parameters(*reflection->MutableMessage(&message, field), parameters, functions);
    }
  }
  if (message.GetDescriptor() == Expression::descriptor()) {
    auto &expr = static_cast<Expression &>(message);
    if (!expr.has_scalar_function()) return;
    auto &fn = *expr.mutable_scalar_function();
    if (fn.function_reference() == functions.divide) bind_division(fn);
    else if (fn.function_reference() == functions.like && fn.arguments_size() == 3) bind_like(fn);
  } else if (message.GetDescriptor() == ::substrait::FetchRel::descriptor()) {
    auto &fetch = static_cast<::substrait::FetchRel &>(message);
    // Lower to the integer fields consumed by the pinned Substrait importer.
    if (fetch.has_count_expr()) fetch.set_count(fetch_bound(fetch.count_expr(), functions));
    if (fetch.has_offset_expr()) fetch.set_offset(fetch_bound(fetch.offset_expr(), functions));
  }
}

} // namespace

const SubstraitPlan *export_substrait_plan(ObLogPlan &plan, ObIAllocator &allocator,
                                          std::string_view input_prefix)
{
  return PlanExporter(input_prefix).build(plan, allocator);
}

std::string bind_substrait_plan(const SubstraitPlan &plan, const ParamStore &parameters)
{
  if (!plan.needs_binding) return {plan.data, plan.size};
  ::substrait::Plan execution;
  if (!execution.ParseFromArray(plan.data, static_cast<int>(plan.size)))
    throw std::runtime_error("Cannot decode cached Substrait template");
  bind_parameters(execution, parameters, bound_functions(execution));
  return serialize(execution);
}
} // namespace oceanbase::sql
