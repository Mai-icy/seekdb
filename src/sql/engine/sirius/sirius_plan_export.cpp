// Copyright (c) 2026 OceanBase.
// SPDX-License-Identifier: Apache-2.0
#include "sirius_plan_export.h"

#include "common/timezone/ob_time_convert.h"
#include "sql/optimizer/ob_log_distinct.h"
#include "sql/optimizer/ob_log_group_by.h"
#include "sql/optimizer/ob_log_plan.h"
#include "sql/optimizer/ob_log_subplan_scan.h"
#include "sql/optimizer/ob_log_table_scan.h"
#include "sql/resolver/dml/ob_select_stmt.h"

#include <algorithm>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

namespace oceanbase { namespace sql {
using namespace common;
namespace {

constexpr size_t max_plan_bytes = 16 * 1024 * 1024;
using Columns = std::vector<const ObRawExpr *>;

SiriusPlanString copy_text(ObIAllocator &allocator, const ObString &text)
{
  const size_t size = text.length();
  if (!size) return {};
  if (size > max_plan_bytes) throw std::length_error("Sirius plan text exceeds 16 MiB");
  auto *data = static_cast<char *>(allocator.alloc(size));
  if (!data) throw std::bad_alloc();
  std::memcpy(data, text.ptr(), size);
  return {data, size};
}

SiriusPlanType expression_type(const ObRawExpr &expr)
{
  const auto &type = expr.get_result_type();
  switch (type.get_type()) {
    case ObNullType: case ObIntType: return {SIRIUS_TYPE_I64, 0, 0};
    case ObTinyIntType: return {SIRIUS_TYPE_I8, 0, 0};
    case ObSmallIntType: return {SIRIUS_TYPE_I16, 0, 0};
    case ObMediumIntType: case ObInt32Type: return {SIRIUS_TYPE_I32, 0, 0};
    case ObFloatType: return {SIRIUS_TYPE_FP32, 0, 0};
    case ObDoubleType: return {SIRIUS_TYPE_FP64, 0, 0};
    case ObMySQLDateType: case ObDateType: return {SIRIUS_TYPE_DATE, 0, 0};
    case ObCharType: case ObVarcharType: return {SIRIUS_TYPE_STRING, 0, 0};
    case ObNumberType: case ObDecimalIntType:
      if (type.get_precision() > 0 && type.get_scale() >= 0 && type.get_scale() <= 38
          && type.get_scale() <= type.get_precision())
        return {SIRIUS_TYPE_DECIMAL, std::min<int>(38, type.get_precision()), type.get_scale()};
      if (type.get_type() == ObNumberType && type.get_precision() <= 0)
        return {SIRIUS_TYPE_NUMBER, 0, 0};
      break;
    default: break;
  }
  throw std::runtime_error("Native Sirius plan: unsupported type " + std::to_string(type.get_type())
      + " precision " + std::to_string(type.get_precision()) + " scale " + std::to_string(type.get_scale())
      + " expression " + std::to_string(expr.get_expr_type()));
}

SiriusPlanFunction predicate(ObItemType type)
{
  switch (type) {
    case T_OP_EQ: return SIRIUS_FN_EQUAL;
    case T_OP_NE: return SIRIUS_FN_NOT_EQUAL;
    case T_OP_LT: return SIRIUS_FN_LT;
    case T_OP_LE: return SIRIUS_FN_LTE;
    case T_OP_GT: return SIRIUS_FN_GT;
    case T_OP_GE: return SIRIUS_FN_GTE;
    case T_OP_AND: return SIRIUS_FN_AND;
    case T_OP_OR: return SIRIUS_FN_OR;
    case T_OP_NOT: return SIRIUS_FN_NOT;
    case T_OP_IS: return SIRIUS_FN_IS_NULL;
    case T_OP_IS_NOT: return SIRIUS_FN_IS_NOT_NULL;
    default: throw std::runtime_error("Native Sirius plan: unsupported expression " + std::to_string(type));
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
  const SiriusPlanRelation *plan = nullptr;
  Columns columns;
};

class PlanExporter {
public:
  explicit PlanExporter(ObIAllocator &allocator) : allocator_(allocator) {}

  const SiriusPlanRelation *build(ObLogPlan &plan)
  {
    if (!plan.get_plan_root()) throw std::runtime_error("Native Sirius plan: empty plan");
    const bool ordered = plan.get_stmt() && !plan.get_stmt()->get_order_items().empty();
    return relation(*plan.get_plan_root(), ordered, 0).plan;
  }

private:
  void account(size_t bytes)
  {
    if (bytes > max_plan_bytes - bytes_) throw std::length_error("Native Sirius plan exceeds 16 MiB");
    bytes_ += bytes;
  }

  template<class T>
  const T *store(const T *items, size_t count)
  {
    if (!count) return nullptr;
    if (count > max_plan_bytes / sizeof(T)) throw std::length_error("Native Sirius plan exceeds 16 MiB");
    account(count * sizeof(T));
    auto *data = static_cast<T *>(allocator_.alloc(count * sizeof(T)));
    if (!data) throw std::bad_alloc();
    std::uninitialized_copy_n(items, count, data);
    return data;
  }

  SiriusPlanString store_text(const ObString &text)
  {
    account(text.length());
    return copy_text(allocator_, text);
  }

  SiriusPlanExprs store_exprs(const std::vector<SiriusPlanExpr> &exprs)
  {
    return {store(exprs.data(), exprs.size()), exprs.size()};
  }

  void append(Relation &input, SiriusPlanRelation node)
  {
    node.input = input.plan;
    input.plan = store(&node, 1);
  }

  SiriusPlanExpr expression(const ObRawExpr *expr, const Columns &columns, int depth = 0)
  {
    if (!expr || depth >= 128) throw std::runtime_error("Native Sirius plan: invalid expression depth");
    SiriusPlanExpr out{};
    const auto field = std::find(columns.begin(), columns.end(), expr);
    if (field != columns.end()) {
      out.kind = SIRIUS_EXPR_FIELD;
      out.type = expression_type(*expr);
      out.index = field - columns.begin();
      return out;
    }

    const auto kind = expr->get_expr_type();
    // These optimizer filters prune candidates. The exported logical predicates
    // still decide which rows qualify.
    if (kind == T_OP_PUSHDOWN_TOPN_FILTER || kind == T_OP_RUNTIME_FILTER || kind == T_OP_LOCAL_DYNAMIC_FILTER) {
      out.kind = SIRIUS_EXPR_LITERAL;
      out.type.kind = SIRIUS_TYPE_BOOL;
      out.value = {SIRIUS_VALUE_BOOL, 1, {}};
    } else if (expr->is_exec_param_expr()) {
      return expression(static_cast<const ObExecParamRawExpr *>(expr)->get_ref_expr(), columns, depth + 1);
    } else if (expr->is_const_raw_expr()) {
      const auto &value = static_cast<const ObConstRawExpr *>(expr)->get_value();
      out.type = expression_type(*expr);
      if (value.is_unknown()) {
        out.kind = SIRIUS_EXPR_PARAMETER;
        out.index = value.get_unknown();
      } else {
        out.kind = SIRIUS_EXPR_LITERAL;
        out.value = sirius_plan_value(value, allocator_);
        account(out.value.text.size);
      }
    } else if (expr->is_column_ref_expr() || expr->is_aggr_expr() || expr->is_param_expr()) {
      throw std::runtime_error("Native Sirius plan: unbound expression " + std::to_string(kind));
    } else if (kind == T_FUN_SYS_CAST) {
      const auto *child = expr->get_param_expr(0);
      const auto &target = expr->get_result_type();
      const auto &source = child->get_result_type();
      // The Decimal128 carrier already holds the value of a wider metadata-only cast.
      if ((target.get_type() == ObDecimalIntType || target.get_type() == ObNumberType)
          && target.get_precision() > 38 && source.get_precision() > 0
          && target.get_scale() >= source.get_scale()
          && target.get_precision() - target.get_scale() >= source.get_precision() - source.get_scale())
        return expression(child, columns, depth + 1);
      const auto argument = expression(child, columns, depth + 1);
      out.kind = SIRIUS_EXPR_CAST;
      out.type = expression_type(*expr);
      out.arguments = {store(&argument, 1), 1};
    } else {
      out.kind = SIRIUS_EXPR_CALL;
      out.type.kind = SIRIUS_TYPE_BOOL;
      out.function = predicate(kind);
      int64_t count = expr->get_param_count();
      if (kind == T_OP_IS || kind == T_OP_IS_NOT) {
        const auto *rhs = expr->get_param_expr(1);
        if (!rhs->is_const_raw_expr() || !static_cast<const ObConstRawExpr *>(rhs)->get_value().is_null())
          throw std::runtime_error("Native Sirius plan: only IS NULL and IS NOT NULL are supported");
        count = 1;
      }

      const bool comparison = kind == T_OP_EQ || kind == T_OP_NE || kind == T_OP_LT
          || kind == T_OP_LE || kind == T_OP_GT || kind == T_OP_GE;
      std::vector<SiriusPlanExpr> arguments;
      for (int64_t i = 0; i < count; ++i) {
        const auto *arg = expr->get_param_expr(i);
        if (comparison && arg->get_result_type().is_string_type())
          throw std::runtime_error("Sirius string comparisons require collation handling");
        arguments.push_back(expression(arg, columns, depth + 1));
      }
      out.arguments = store_exprs(arguments);
    }
    return out;
  }

  void filter(Relation &input, const ObIArray<ObRawExpr *> &conditions)
  {
    for (int64_t i = 0; i < conditions.count(); ++i) {
      const auto condition = expression(conditions.at(i), input.columns);
      SiriusPlanRelation node{};
      node.kind = SIRIUS_REL_FILTER;
      node.expressions = {store(&condition, 1), 1};
      append(input, node);
    }
  }

  void project(Relation &input, const ObIArray<ObRawExpr *> &output, const TableItem *derived = nullptr)
  {
    if (output.empty() && !derived) return;
    std::vector<SiriusPlanExpr> values;
    Columns columns;
    for (int64_t i = 0; i < output.count(); ++i) {
      const auto *expr = output.at(i);
      const auto *value = expr;
      if (derived) {
        if (!expr->is_column_ref_expr()) throw std::runtime_error("Native Sirius plan: invalid derived column");
        const auto index = static_cast<const ObColumnRefRawExpr *>(expr)->get_column_id() - OB_APP_MIN_COLUMN_ID;
        if (index >= derived->ref_query_->get_select_item_size())
          throw std::runtime_error("Native Sirius plan: derived ordinal out of range");
        value = derived->ref_query_->get_select_item(index).expr_;
      }
      values.push_back(expression(value, input.columns));
      columns.push_back(expr);
    }
    SiriusPlanRelation node{};
    node.kind = SIRIUS_REL_PROJECT;
    node.expressions = store_exprs(values);
    append(input, node);
    input.columns = std::move(columns);
  }

  template<class Groups, class Aggregates>
  void aggregate(Relation &input, const Groups &groups, const Aggregates &aggs)
  {
    std::vector<SiriusPlanExpr> keys;
    std::vector<SiriusPlanMeasure> measures;
    Columns columns;
    for (int64_t i = 0; i < groups.count(); ++i) {
      const auto *key = groups.at(i);
      if (key->get_result_type().is_string_type())
        throw std::runtime_error("Sirius string grouping requires collation handling");
      keys.push_back(expression(key, input.columns));
      columns.push_back(key);
    }
    for (int64_t i = 0; i < aggs.count(); ++i) {
      const auto &agg = *static_cast<const ObAggFunRawExpr *>(aggs.at(i));
      const auto kind = agg.get_expr_type();
      if (kind != T_FUN_COUNT && kind != T_FUN_SUM && kind != T_FUN_COUNT_SUM)
        throw std::runtime_error("Sirius aggregates support COUNT and SUM");
      if (agg.is_param_distinct()) throw std::runtime_error("Sirius aggregate DISTINCT is unsupported");
      std::vector<SiriusPlanExpr> arguments;
      for (int64_t j = 0; j < agg.get_real_param_count(); ++j)
        arguments.push_back(expression(agg.get_real_param_exprs().at(j), input.columns));
      measures.push_back({kind == T_FUN_COUNT ? SIRIUS_FN_COUNT : SIRIUS_FN_SUM,
                          expression_type(agg), store_exprs(arguments)});
      columns.push_back(&agg);
    }
    SiriusPlanRelation node{};
    node.kind = SIRIUS_REL_AGGREGATE;
    node.expressions = store_exprs(keys);
    node.measures = store(measures.data(), measures.size());
    node.measure_count = measures.size();
    append(input, node);
    input.columns = std::move(columns);
  }

  Relation read(ObLogTableScan &scan)
  {
    const auto *table = scan.get_plan()->get_stmt()->get_table_item_by_id(scan.get_table_id());
    if (!table) throw std::runtime_error("Native Sirius plan: missing base table");
    if (scan.get_limit_expr() || scan.get_offset_expr())
      throw std::runtime_error("Native Sirius plan: LIMIT/OFFSET are unsupported");

    Relation input;
    const bool storage_aggregate = !scan.get_pushdown_aggr_exprs().empty();
    for (int64_t i = 0; i < scan.get_access_exprs().count(); ++i) {
      const auto *expr = scan.get_access_exprs().at(i);
      if ((storage_aggregate && expr->is_aggr_expr()) || expr->get_expr_type() == T_PSEUDO_GROUP_ID) continue;
      if (!expr->is_column_ref_expr())
        throw std::runtime_error("Native Sirius plan: non-column scan access");
      input.columns.push_back(expr);
    }
    for (int64_t i = 0; i < scan.get_range_conditions().count(); ++i)
      include_range_columns(scan.get_range_conditions().at(i), scan.get_table_id(), input.columns);
    std::vector<SiriusPlanString> names;
    for (const auto *expr : input.columns)
      names.push_back(store_text(static_cast<const ObColumnRefRawExpr *>(expr)->get_column_name()));
    SiriusPlanRelation node{};
    node.kind = SIRIUS_REL_READ;
    node.table = store_text(table->table_name_);
    node.columns = store(names.data(), names.size());
    node.column_count = names.size();
    append(input, node);
    filter(input, scan.get_range_conditions());
    filter(input, scan.get_startup_exprs());
    filter(input, scan.get_filter_exprs());
    if (storage_aggregate)
      aggregate(input, scan.get_pushdown_groupby_columns(), scan.get_pushdown_aggr_exprs());
    return input;
  }

  Relation relation(ObLogicalOperator &op, bool ordered, int depth)
  {
    if (depth >= 128) throw std::runtime_error("Native Sirius plan: relation depth exceeds 128");
    using namespace log_op_def;
    const auto kind = op.get_type();
    Relation input;
    switch (kind) {
      case LOG_TABLE_SCAN:
        input = read(static_cast<ObLogTableScan &>(op));
        break;
      case LOG_TEMP_TABLE_TRANSFORMATION:
        if (op.get_num_of_child() < 1) throw std::runtime_error("Native Sirius plan: empty CTE");
        input = relation(*op.get_child(op.get_num_of_child() - 1), ordered, depth + 1);
        break;
      case LOG_GROUP_BY:
      case LOG_DISTINCT:
      case LOG_SUBPLAN_SCAN:
      case LOG_EXCHANGE:
      case LOG_MATERIAL:
      case LOG_GRANULE_ITERATOR:
        if (op.get_num_of_child() != 1) throw std::runtime_error("Native Sirius plan: missing unary input");
        input = relation(*op.get_child(0), ordered && kind != LOG_GROUP_BY, depth + 1);
        break;
      default:
        throw std::runtime_error("Native Sirius plan: unsupported operator " + std::string(op.get_name()));
    }

    if (kind == LOG_GROUP_BY) {
      auto &group = static_cast<ObLogGroupBy &>(op);
      if (group.has_rollup() || group.is_push_down() || group.is_three_stage_aggr())
        throw std::runtime_error("Native Sirius plan: rollup/partial aggregation needs normalization");
      aggregate(input, group.get_group_by_exprs(), group.get_aggr_funcs());
    } else if (kind == LOG_DISTINCT) {
      auto &distinct = static_cast<ObLogDistinct &>(op);
      ObSEArray<ObAggFunRawExpr *, 1> measures;
      aggregate(input, distinct.get_distinct_exprs(), measures);
    } else if (kind == LOG_SUBPLAN_SCAN) {
      auto &scan = static_cast<ObLogSubPlanScan &>(op);
      const auto *table = op.get_plan()->get_stmt()->get_table_item_by_id(scan.get_subquery_id());
      if (!table || !table->ref_query_) throw std::runtime_error("Native Sirius plan: missing derived table schema");
      project(input, scan.get_access_exprs(), table);
    }

    if (kind != LOG_TABLE_SCAN) {
      filter(input, op.get_startup_exprs());
      filter(input, op.get_filter_exprs());
    }
    // seekdb may satisfy ORDER BY through an index or an aggregate. The Arrow
    // and GPU paths do not carry that ordering guarantee.
    if (ordered && (kind == LOG_TABLE_SCAN || kind == LOG_GROUP_BY) && !op.get_op_ordering().empty())
      throw std::runtime_error("Native Sirius plan: ordering is unsupported");
    project(input, op.get_output_exprs());
    return input;
  }

  ObIAllocator &allocator_;
  size_t bytes_ = 0;
};

} // namespace

SiriusPlanValue sirius_plan_value(const ObObj &value, ObIAllocator &allocator)
{
  if (value.is_null()) return {};
  if (value.is_string_type()) return {SIRIUS_VALUE_STRING, 0, copy_text(allocator, value.get_string())};
  if (ob_is_int_tc(value.get_type())) return {SIRIUS_VALUE_INTEGER, value.get_int(), {}};
  if (value.get_type() == ObMySQLDateType) {
    const auto d = value.get_mysql_date();
    int32_t date = 0;
    if (!d.year_ || !d.month_ || !d.day_ || ObTimeConverter::mdate_to_date(d, date, 0) != OB_SUCCESS)
      throw std::runtime_error("Native Sirius plan: invalid MySQL date");
    return {SIRIUS_VALUE_INTEGER, date, {}};
  }
  if (value.is_date()) return {SIRIUS_VALUE_INTEGER, value.get_date(), {}};
  if (!value.is_numeric_type())
    throw std::runtime_error("Native Sirius plan: unsupported parameter/literal type");
  char buffer[256];
  int64_t pos = 0;
  if (value.print_plain_str_literal(buffer, sizeof(buffer), pos) != OB_SUCCESS)
    throw std::runtime_error("Native Sirius plan: cannot encode numeric literal");
  return {SIRIUS_VALUE_NUMBER, 0, copy_text(allocator, ObString(pos, buffer))};
}

const SiriusPlanRelation *export_sirius_plan(ObLogPlan &plan, ObIAllocator &allocator)
{
  return PlanExporter(allocator).build(plan);
}

} } // namespace oceanbase::sql
