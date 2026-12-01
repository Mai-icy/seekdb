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
#include "share/schema/ob_table_schema.h"
#include "sql/engine/basic/decimal128_encoding.h"
#include "sql/optimizer/ob_log_distinct.h"
#include "sql/optimizer/ob_log_group_by.h"
#include "sql/optimizer/ob_log_plan.h"
#include "sql/optimizer/ob_log_subplan_scan.h"
#include "sql/optimizer/ob_log_table_scan.h"
#include "sql/resolver/dml/ob_select_stmt.h"

#include <algorithm>
#include <charconv>
#include <cstring>
#include <limits>
#include <map>
#include <new>
#include <stdexcept>
#include <string_view>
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
      if (value.get_type() == ObMySQLDateType) {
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
      if (precision > 38 || scale > precision)
        throw std::runtime_error("Substrait DECIMAL exceeds the Decimal128 envelope");
      std::string bytes;
      append_decimal128(bytes, text.data(), text.size(), precision, scale);
      auto *decimal = out.mutable_decimal();
      decimal->set_value(std::move(bytes));
      decimal->set_precision(precision);
      decimal->set_scale(scale);
      return;
    }
    default: break;
  }
  throw std::runtime_error("Unsupported Substrait literal");
}

const char *predicate(ObItemType kind)
{
  switch (kind) {
    case T_OP_EQ: return "equal";
    case T_OP_NE: return "not_equal";
    case T_OP_LT: return "lt";
    case T_OP_LE: return "lte";
    case T_OP_GT: return "gt";
    case T_OP_GE: return "gte";
    case T_OP_AND: return "and";
    case T_OP_OR: return "or";
    case T_OP_NOT: return "not";
    case T_OP_IS: return "is_null";
    case T_OP_IS_NOT: return "is_not_null";
    default: throw std::runtime_error("Unsupported Substrait predicate " + std::to_string(kind));
  }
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

struct Relation {
  ::substrait::Rel node;
  Columns columns;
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
  explicit PlanExporter(std::string_view named_input) : named_input_(named_input) {}

  const SubstraitPlan *build(ObLogPlan &plan, ObIAllocator &allocator)
  {
    if (!plan.get_plan_root()) throw std::runtime_error("Empty Substrait plan");
    const bool ordered = plan.get_stmt() && !plan.get_stmt()->get_order_items().empty();
    auto root = relation(*plan.get_plan_root(), ordered, 0);
    if (column_ids_.empty() || root.columns.empty() || root.columns.size() > 1024)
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
    const auto *ids = copy(allocator, column_ids_.data(), column_ids_.size());
    auto *memory = allocator.alloc(sizeof(SubstraitPlan));
    if (!memory) throw std::bad_alloc();
    return new (memory) SubstraitPlan{data, bytes.size(), table_id_, table_version_,
                                    ids, column_ids_.size(), has_parameters_};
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

  void expression(Expression &out, const ObRawExpr *expr, const Columns &columns, int depth = 0)
  {
    if (!expr || depth >= 128) throw std::runtime_error("Invalid Substrait expression depth");
    const auto field = std::find(columns.begin(), columns.end(), expr);
    if (field != columns.end()) {
      auto *ref = out.mutable_selection();
      ref->mutable_root_reference();
      ref->mutable_direct_reference()->mutable_struct_field()->set_field(field - columns.begin());
      return;
    }

    const auto kind = expr->get_expr_type();
    // These optimizer filters prune candidates. The exported logical predicates
    // still decide which rows qualify.
    if (kind == T_OP_PUSHDOWN_TOPN_FILTER || kind == T_OP_RUNTIME_FILTER || kind == T_OP_LOCAL_DYNAMIC_FILTER) {
      out.mutable_literal()->set_boolean(true);
    } else if (expr->is_exec_param_expr()) {
      expression(out, static_cast<const ObExecParamRawExpr *>(expr)->get_ref_expr(), columns, depth + 1);
    } else if (expr->is_const_raw_expr()) {
      const auto &value = static_cast<const ObConstRawExpr *>(expr)->get_value();
      if (value.is_unknown()) {
        const auto index = value.get_unknown();
        if (index < 0 || index > std::numeric_limits<uint32_t>::max())
          throw std::runtime_error("Invalid Substrait parameter index");
        auto *parameter = out.mutable_dynamic_parameter();
        parameter->set_parameter_reference(static_cast<uint32_t>(index));
        set_expression_type(*parameter->mutable_type(), *expr);
        has_parameters_ = true;
      } else {
        Type type;
        set_expression_type(type, *expr);
        set_literal(*out.mutable_literal(), value, type);
      }
    } else if (expr->is_column_ref_expr() || expr->is_aggr_expr() || expr->is_param_expr()) {
      throw std::runtime_error("Unbound Substrait expression " + std::to_string(kind));
    } else if (kind == T_FUN_SYS_CAST) {
      const auto *child = expr->get_param_expr(0);
      const auto &target = expr->get_result_type();
      const auto &source = child->get_result_type();
      // A wider metadata-only decimal cast can reuse the existing Decimal128 carrier.
      if ((target.get_type() == ObDecimalIntType || target.get_type() == ObNumberType)
          && target.get_precision() > 38 && source.get_precision() > 0
          && target.get_scale() >= source.get_scale()
          && target.get_precision() - target.get_scale() >= source.get_precision() - source.get_scale()) {
        expression(out, child, columns, depth + 1);
        return;
      }
      const int width = integer_width(source.get_type());
      if (!width || width > integer_width(target.get_type()))
        throw std::runtime_error("Substrait casts support widening signed integers");
      auto *cast = out.mutable_cast();
      expression(*cast->mutable_input(), child, columns, depth + 1);
      set_expression_type(*cast->mutable_type(), *expr);
      cast->set_failure_behavior(Expression::Cast::FAILURE_BEHAVIOR_THROW_EXCEPTION);
    } else {
      const char *name = predicate(kind);
      const bool boolean = kind == T_OP_AND || kind == T_OP_OR || kind == T_OP_NOT;
      auto *call = out.mutable_scalar_function();
      call->set_function_reference(function(name, boolean ? "functions_boolean" : "functions_comparison"));
      call->mutable_output_type()->mutable_bool_()->set_nullability(nullable);
      int64_t count = expr->get_param_count();
      if (kind == T_OP_IS || kind == T_OP_IS_NOT) {
        const auto *rhs = expr->get_param_expr(1);
        if (!rhs->is_const_raw_expr() || !static_cast<const ObConstRawExpr *>(rhs)->get_value().is_null())
          throw std::runtime_error("Substrait supports only IS NULL and IS NOT NULL");
        count = 1;
      }

      const bool comparison = kind == T_OP_EQ || kind == T_OP_NE || kind == T_OP_LT
          || kind == T_OP_LE || kind == T_OP_GT || kind == T_OP_GE;
      for (int64_t i = 0; i < count; ++i) {
        const auto *arg = expr->get_param_expr(i);
        if (comparison && arg->get_result_type().is_string_type())
          throw std::runtime_error("Substrait string comparison requires matching collation");
        expression(*call->add_arguments()->mutable_value(), arg, columns, depth + 1);
      }
    }
  }

  void filter(Relation &input, const ObIArray<ObRawExpr *> &conditions)
  {
    for (int64_t i = 0; i < conditions.count(); ++i) {
      ::substrait::Rel node;
      auto *filter = node.mutable_filter();
      expression(*filter->mutable_condition(), conditions.at(i), input.columns);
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
    project->mutable_input()->Swap(&input.node);
    input.node.Swap(&node);
    input.columns = std::move(columns);
  }

  template <class Groups, class Aggregates>
  void aggregate(Relation &input, const Groups &groups, const Aggregates &aggs)
  {
    ::substrait::Rel node;
    auto *aggregate = node.mutable_aggregate();
    auto *grouping = aggregate->add_groupings();
    Columns columns;
    for (int64_t i = 0; i < groups.count(); ++i) {
      const auto *key = groups.at(i);
      if (key->get_result_type().is_string_type())
        throw std::runtime_error("Substrait string grouping requires matching collation");
      expression(*aggregate->add_grouping_expressions(), key, input.columns);
      grouping->add_expression_references(i);
      columns.push_back(key);
    }
    for (int64_t i = 0; i < aggs.count(); ++i) {
      const auto &agg = *static_cast<const ObAggFunRawExpr *>(aggs.at(i));
      const auto kind = agg.get_expr_type();
      if (kind != T_FUN_COUNT && kind != T_FUN_SUM && kind != T_FUN_COUNT_SUM)
        throw std::runtime_error("Substrait exporter supports COUNT and SUM");
      if (agg.is_param_distinct()) throw std::runtime_error("Substrait aggregate DISTINCT is unsupported");
      auto *measure = aggregate->add_measures()->mutable_measure();
      measure->set_phase(::substrait::AGGREGATION_PHASE_INITIAL_TO_RESULT);
      measure->set_invocation(::substrait::AggregateFunction::AGGREGATION_INVOCATION_ALL);
      measure->set_function_reference(kind == T_FUN_COUNT ? function("count", "functions_aggregate_generic")
                                                         : function("sum", "functions_arithmetic"));
      set_expression_type(*measure->mutable_output_type(), agg);
      if (measure->output_type().kind_case() == Type::KIND_NOT_SET)
        throw std::runtime_error("Unsupported unqualified Substrait aggregate type");
      for (int64_t j = 0; j < agg.get_real_param_count(); ++j)
        expression(*measure->add_arguments()->mutable_value(), agg.get_real_param_exprs().at(j), input.columns);
      columns.push_back(&agg);
    }
    aggregate->mutable_input()->Swap(&input.node);
    input.node.Swap(&node);
    input.columns = std::move(columns);
  }

  void add_read_column(::substrait::NamedStruct &schema, const ObColumnSchemaV2 &column)
  {
    if (column.is_hidden() || column.is_generated_column() || column_ids_.size() == 64 ||
        std::find(column_ids_.begin(), column_ids_.end(), column.get_column_id()) != column_ids_.end())
      throw std::runtime_error("Invalid Substrait scan column");
    const auto name = column.get_column_name_str();
    schema.add_names(name.ptr(), name.length());
    const auto accuracy = column.get_accuracy();
    auto *type = schema.mutable_struct_()->add_types();
    set_type(*type, column.get_data_type(), accuracy.get_precision(), accuracy.get_scale());
    if (type->kind_case() == Type::KIND_NOT_SET)
      throw std::runtime_error("Substrait scan requires a concrete column type");
    column_ids_.push_back(column.get_column_id());
  }

  Relation read(ObLogTableScan &scan)
  {
    if (table_id_ || scan.get_limit_expr() || scan.get_offset_expr())
      throw std::runtime_error("Substrait export requires one scan without LIMIT/OFFSET");
    auto *guard = scan.get_plan()->get_optimizer_context().get_sql_schema_guard();
    const ObTableSchema *table = nullptr;
    if (!guard || guard->get_table_schema(scan.get_ref_table_id(), table) != OB_SUCCESS || !table)
      throw std::runtime_error("Cannot resolve Substrait input table");
    table_id_ = table->get_table_id();
    table_version_ = table->get_schema_version();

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
    const auto name = named_input_.empty()
        ? std::string_view(table_name.ptr(), table_name.length()) : named_input_;
    read->mutable_named_table()->add_names(std::string(name));
    auto *schema = read->mutable_base_schema();
    schema->mutable_struct_()->set_nullability(Type::NULLABILITY_REQUIRED);
    for (const auto *expr : input.columns) {
      const auto id = static_cast<const ObColumnRefRawExpr *>(expr)->get_column_id();
      const auto *column = table->get_column_schema(id);
      if (!column) throw std::runtime_error("Missing Substrait scan column");
      add_read_column(*schema, *column);
    }
    if (input.columns.empty()) {
      // Keep one physical column to carry cardinality for COUNT(*).
      auto column = table->column_begin();
      while (column != table->column_end() && (*column)->is_hidden()) ++column;
      if (column == table->column_end()) throw std::runtime_error("No Substrait scan column");
      add_read_column(*schema, **column);
      input.columns.push_back(nullptr);
    }
    filter(input, scan.get_range_conditions());
    filter(input, scan.get_startup_exprs());
    filter(input, scan.get_filter_exprs());
    if (storage_aggregate)
      aggregate(input, scan.get_pushdown_groupby_columns(), scan.get_pushdown_aggr_exprs());
    return input;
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
      case LOG_TEMP_TABLE_TRANSFORMATION:
        if (op.get_num_of_child() < 1) throw std::runtime_error("Substrait export: empty CTE");
        input = relation(*op.get_child(op.get_num_of_child() - 1), ordered, depth + 1);
        break;
      case LOG_GROUP_BY:
      case LOG_DISTINCT:
      case LOG_SUBPLAN_SCAN:
      case LOG_EXCHANGE:
      case LOG_MATERIAL:
      case LOG_GRANULE_ITERATOR:
        if (op.get_num_of_child() != 1) throw std::runtime_error("Substrait export: missing unary input");
        input = relation(*op.get_child(0), ordered && kind != LOG_GROUP_BY, depth + 1);
        break;
      default:
        throw std::runtime_error("Substrait export: unsupported operator " + std::string(op.get_name()));
    }

    if (kind == LOG_GROUP_BY) {
      auto &group = static_cast<ObLogGroupBy &>(op);
      if (group.has_rollup() || group.is_push_down() || group.is_three_stage_aggr())
        throw std::runtime_error("Substrait export: rollup/partial aggregation needs normalization");
      aggregate(input, group.get_group_by_exprs(), group.get_aggr_funcs());
    } else if (kind == LOG_DISTINCT) {
      auto &distinct = static_cast<ObLogDistinct &>(op);
      ObSEArray<ObAggFunRawExpr *, 1> measures;
      aggregate(input, distinct.get_distinct_exprs(), measures);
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
    if (ordered && (kind == LOG_TABLE_SCAN || kind == LOG_GROUP_BY) && !op.get_op_ordering().empty())
      throw std::runtime_error("Substrait export: ordering is unsupported");
    project(input, op.get_output_exprs());
    return input;
  }

  const std::string_view named_input_;
  ::substrait::Plan plan_;
  std::map<std::string_view, uint32_t> functions_;
  std::map<std::string_view, uint32_t> urns_;
  std::vector<uint64_t> column_ids_;
  uint64_t table_id_ = 0;
  int64_t table_version_ = 0;
  bool has_parameters_ = false;
};

void bind_parameters(google::protobuf::Message &message, const ParamStore &parameters)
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
        bind_parameters(*reflection->MutableRepeatedMessage(&message, field, i), parameters);
    } else {
      bind_parameters(*reflection->MutableMessage(&message, field), parameters);
    }
  }
}

} // namespace

const SubstraitPlan *export_substrait_plan(ObLogPlan &plan, ObIAllocator &allocator,
                                          std::string_view named_input)
{
  return PlanExporter(named_input).build(plan, allocator);
}

std::string bind_substrait_plan(const SubstraitPlan &plan, const ParamStore &parameters)
{
  if (!plan.has_parameters) return {plan.data, plan.size};
  ::substrait::Plan execution;
  if (!execution.ParseFromArray(plan.data, static_cast<int>(plan.size)))
    throw std::runtime_error("Cannot decode cached Substrait template");
  bind_parameters(execution, parameters);
  return serialize(execution);
}
} // namespace oceanbase::sql
