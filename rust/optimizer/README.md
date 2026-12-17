# SeekDB Rust SQL 优化器

读一条 SELECT 的计划时，可以依次问三个问题。哪些表达式可以等价改写？有哪些合法的读法？现有统计能证明哪种读法更便宜？

V1 由显式的查询规划流程串联各阶段。**局部改写按属性注册，扫描和连接由专门的函数选路，执行器只执行选定的计划。** 这让常量折叠只需实现一条规则，也让多表连接能使用独立的搜索算法。

## 1. 从 SQL 到第一行结果

```mermaid
flowchart TD
    Q[SQL] --> B[解析、绑定、权限检查]
    B --> W[展开视图和虚拟列，整理 AND 条件]
    W --> L[构造 LogicalPlan]
    L --> P[逐查询块运行 Pipeline]
    P --> F[谓词简化和规范化]
    F --> S[单表选路]
    F --> J[连接顺序搜索和探测键选择]
    C[目录中的键、索引、行数] --> S
    C --> J
    S --> G[映射列槽，构造 PhysicalNode]
    J --> G
    G --> E[按语句快照读取、过滤、投影和输出]
```

| 想查什么 | 代码入口 | 关键对象与约束 |
| --- | --- | --- |
| SQL 如何进入优化器 | [sql/select.rs](../sql/src/select.rs) 的 `prepare_select` 和 `plan_observing_rewrite` | 绑定列、运算符和权限。展开视图时检查递归及所引用的列 |
| Rewrite 改了什么 | [rewrite/lib.rs](../rewrite/src/lib.rs) 的 `expand`、`expand_virtuals`、`query` | 递归处理查询块，将顶层 AND 整理为多个条件，保留 OR 的语义 |
| 逻辑树有哪些节点 | [lib.rs](src/lib.rs) 的 `optimize` 和 [logical_plan.rs](src/logical_plan.rs) | `Scan`、`Filter`、`Join`、`Project`、聚合、窗口、去重、排序和分页。另有常量行、函数、集合分支、派生表和子查询节点 |
| 谁安排规则 | [pipeline.rs](src/pipeline.rs) 和 [rules.rs](src/rules.rs) | `Pipeline::optimize_block` 调用局部规则，独立的连接块才尝试重排 |
| 哪些索引可用 | [catalog/relation.rs](../catalog/src/relation.rs)、[sql/rows.rs](../sql/src/rows.rs) | 目录提供真实键数、编码、主键和表行数。候选枚举只看元数据，跳过不适用的部分索引和继承表 |
| 如何比较扫描 | [access.rs](src/access.rs)、[cost.rs](src/cost.rs)、[codegen/access.rs](../codegen/src/access.rs) | 推导整数范围，比较主键与二级索引。显式提示先限制候选 |
| 如何重排连接 | [reorder.rs](src/reorder.rs)、[join.rs](src/join.rs) | 校验语义、构造连接图、搜索左深树，再恢复逻辑列身份 |
| 如何生成可执行计划 | [codegen/query.rs](../codegen/src/query.rs) 的 `generate_block` 和 [lower.rs](../codegen/src/lower.rs) 的 `project_query` | `ProjectionSpec` 汇集投影、条件、分组、排序和去重。将已绑定的列映射到输入槽，保留输出来源和参数 |
| 如何读数据 | [executor/plan.rs](../executor/src/plan.rs)、[execute.rs](../executor/src/execute.rs)、[sql/rows/scan.rs](../sql/src/rows/scan.rs) | `PhysicalNode` 组织算子，`ScanAccess` 区分普通、并行、二级索引、全文和向量读取。执行时打开选定的存储并检查取消 |

**三个容易混淆的编号**。列的 `CatalogColumnId` 只在表内唯一，`RelationIndex` 标识查询中的表，`InputSlot` 是当前算子看到的行内位置。重排表或缩减行宽后必须重新映射槽位。即使两张表都有 id 列，也不能只凭列号移动过滤条件。

## 2. 用一组表跟踪计划

在空库执行下面的建表语句。示例先保留未收集统计的状态，方便观察默认选路。具体缩进和上层投影节点可能随 EXPLAIN 格式变化。

```sql
CREATE TABLE buyers(id INT PRIMARY KEY, region INT);
CREATE TABLE orders(id INT PRIMARY KEY, region INT, buyer INT);
CREATE INDEX orders_buyer ON orders(buyer);
INSERT INTO buyers VALUES (1,8),(2,9),(3,7);
INSERT INTO orders VALUES (1,8,1),(2,8,1),(3,9,1),(4,NULL,1),(5,9,2),(6,8,NULL);
```

### 主键与剩余条件

```sql
EXPLAIN SELECT id FROM orders WHERE id = 1 + 2 * 2 ORDER BY id;
EXPLAIN SELECT id FROM orders WHERE 1 < id AND 6 > id AND id >= 3 ORDER BY id;
```

第一条把常量算成 5，走 `PRIMARY KEY LOOKUP`。主键最多返回一行，可以去掉物理排序。第二条把列移到左侧，得到三个范围的交集 [3, 5]，走 `PRIMARY KEY RANGE SCAN`，返回 3、4、5。

推导边界只缩小读取范围。执行器仍逐行验证原条件，例如 i64 最大值再加 1 会饱和，严格大于该最大值的条件必须返回空集。常量求值失败或类型变化时，规则保留原表达式。

### 为什么高频值会变慢

```sql
EXPLAIN SELECT id FROM orders WHERE buyer = 1 ORDER BY id;
EXPLAIN SELECT region FROM orders WHERE buyer = 1 ORDER BY id;
EXPLAIN SELECT id FROM orders WHERE buyer = 1 ORDER BY id DESC LIMIT 2;
```

| 查询 | 计划要点 | 实际结果 |
| --- | --- | --- |
| 只取主键，升序 | `INDEX ONLY LOOKUP`，无 Sort | 1、2、3、4 |
| 还要 region | `SECONDARY INDEX LOOKUP`，需要回表 | 8、8、9、NULL |
| 主键降序 | 可以只读索引，仍需 Sort | 4、3 |

普通二级索引查询先找到主键，再按主键取整行。命中 9,000 行就可能多做 9,000 次点查。对于[有符号整数编码](../row-format/src/codec.rs)，非唯一键按「索引值、主键」排列。固定索引值后，[正向游标](../row-store/src/scan.rs)已经按主键升序输出。唯一键最多匹配一行。

`covered_by` 要求投影、条件和排序仅依赖可还原的整数值，排除分组、去重和无法证明安全的表达式。执行器直接构造两个槽位 `[主键, 等值常量]`。只有单个升序主键排序能利用这一顺序，别名先解析到投影表达式。用到了其他列、复合编码或范围查找时，保留普通路径。这里仍要准备表句柄和读快照，省掉的是逐行回表。

### 连接条件放在 ON 还是 WHERE

```sql
EXPLAIN SELECT o.id FROM buyers b JOIN orders o
  ON b.id = o.buyer AND b.id = 1 ORDER BY o.id;

SELECT b.id FROM buyers b LEFT JOIN orders o
  ON b.id = o.buyer AND b.id = 1 WHERE o.id IS NULL ORDER BY b.id;
```

第一条即便沿用原表序，也能对 buyers 做主键点查，再用 orders_buyer 做 `INDEX PROBE`。把 `b.id = 1` 移到 WHERE，仍返回 1、2、3、4。第二条必须保留左表未匹配的 2、3，提前把 ON 条件当作 WHERE 会丢行。

## 3. 代价与回退

基于代价的优化（CBO）只在可用候选间比较相对开销。普通单表选路先处理专用路径和提示。自动模式下主键点查直接返回，主键范围没有等值竞争者时也跳过二级索引枚举。

设 n 为 ANALYZE 提供的表行数，最小取 1。下表的单位是相对读取成本。整数主键范围的预计命中数还受实际区间宽度限制。

| 候选 | 预计命中 h | 代价 |
| --- | --- | --- |
| 全表 | n | n |
| 双边主键范围 | max(1, n / 4) | 1 + h |
| 单边主键范围 | max(1, n / 3) | 1 + h |
| 单键唯一等值 | 1 | 2 + 3h |
| 普通等值 | √n | 2 + 3h |
| 二级范围 | max(1, n / 3) | 2 + 3h |

- 无有效统计时按 `Rank` 依次考虑唯一等值、双边主键、普通等值、单边主键、二级范围、全表。相同索引等级按 OID 稳定决胜。二级整数范围只在启用相应索引偏好时枚举。
- `UNIQUE(code) INCLUDE(extra)` 只有一个搜索键。对于 `UNIQUE(code, extra)`，只给 code 不能推断最多一行。
- 在样例上执行 `ANALYZE orders` 后，查询 `WHERE buyer = 2` 的全表代价为 6，普通索引约为 9.35，计划可切换到全表。两种读法都只返回 id 为 5 的行。
- 在 10,000 行表上，20 行和 9,000 行的普通等值命中目前都估为 100。**覆盖能力在选中索引后判断**。非覆盖查询仍可能受数据倾斜影响。后续应引入列频率和不同值个数，并独立估计回表成本。

### 连接搜索

对 2 到 6 张独立、无提示、无重复表的普通内连接，只有安全的整数列比较和等值边能进入搜索。每次向已连接的表集合追加一张相连的表。统计完整时，用最多 64 个状态保存各子集的最佳代价、预计行数和最后加入的表，从终态倒推表序。主键探测按外表行数计费，非唯一探测还计入匹配行，缺索引时计入构建成本。

统计缺失时保留原序，只有能证明主键点查时才优先把该表放到前面，并沿连通边补齐其他表。外连接、自连接、关联作用域、超过六表和不支持的谓词保留原有规划路径。重排后 `Layout::restore` 恢复未下推条件的逻辑关系号，保证投影和来源不变。

## 4. 怎样扩展优化器

先判断新优化需要哪些信息，再决定接入点。下表中的扩展示例只说明做法。

| 想增加的能力 | 接入点 | 必须验证的条件 |
| --- | --- | --- |
| 改写单条已经绑定的谓词 | `rules.rs` 实现 `Rule`，在 codegen 的 `PIPELINE` 注册 | NULL、类型、溢出、报错时机和重复应用 |
| 合并同一列的多个范围 | `access::signed_range` | 空区间、开闭边界、参数、极值和剩余过滤 |
| 让索引选择识别高频值 | 目录统计、`PlanCatalog` 和 `cost::prefer_index` | 无统计时回退，分别测试稀疏值、高频值、覆盖和非覆盖投影 |
| 增加倒序索引扫描 | `IndexSearch`、行存游标、执行器、EXPLAIN 和排序判定 | 游标确实按所需方向返回，别名、NULL 顺序、LIMIT 和 OFFSET 均正确 |
| 探索新的连接方式 | `reorder` 验证，`join` 估价，`join_inputs` 生成物理算子 | 保留行、重复键、相关引用、输出来源、内存限制和取消 |
| 新增窗口或子查询变换 | 逻辑节点、`generate_block` 和对应的物理算子 | 先明确输入输出列、作用域和基数，再决定能否移动谓词 |

### 例一，接入一条局部规则

用现有 `ColumnOnLeft` 演示。对于 `6 > id`，规则交换两侧并反转比较方向，得到 `id < 6`。完整实现见 [rules.rs](src/rules.rs)。下面是仅处理这个方向的教学版本，可在独立 Pipeline 中测试。

```rust
use optimizer::pipeline::{Phase, Rule};
use query::{Comparison, ComparisonType, Expr, Predicate};

struct LiteralGreater;

impl Rule for LiteralGreater {
    fn order(&self) -> (Phase, u8) { (Phase::Normalize, 10) }
    fn is_idempotent(&self) -> bool { true }

    fn apply(&self, predicate: &mut Predicate) -> bool {
        let Predicate::Compare {
            operator, left, right, comparison_type: ComparisonType::Value,
        } = predicate else { return false };
        if *operator != Comparison::Gt
            || !matches!(left, Expr::SignedInteger { .. })
            || !matches!(right, Expr::Column(c) if c.descriptor().sql_type.is_signed_integer())
        {
            return false;
        }
        std::mem::swap(left, right);
        *operator = Comparison::Lt;
        true
    }
}
```

1. 在 optimizer crate 内实现时，导入路径改为 `crate::pipeline`。只在真正改动后返回 true。上例第二次执行时左侧已是列，因此可声明幂等。
2. 在 [codegen/access.rs](../codegen/src/access.rs) 的 `Pipeline::new(vec![&FoldIntegerKeys(evaluate_integer), &ColumnOnLeft])` 中加入新规则引用。已有规则覆盖了教学示例，实际使用时无需重复注册。
3. 构造 Pipeline 时按 `(Phase, u8)` 稳定排序，先 Simplify 再 Normalize，同阶段数值小的先运行，同值保留注册顺序。每阶段只有一条且声明幂等时只运行一遍。其他组合对每个谓词最多运行四轮，没有变化就停止。前一阶段不会因后一阶段的改写自动重跑。
4. 测试恒等输入、反向比较和连续应用两次。再从 SQL 入口断言计划和结果，确认整数比较能收紧范围，文本比较不会被错误改写。

### 例二，扩展覆盖索引

要支持 `SELECT extra FROM items WHERE code = 11` 使用 `UNIQUE(code) INCLUDE(extra)`，先确认存储是否提供同一快照下可解码的 extra 值。仅知道索引唯一，无法还原 extra。

1. 在目录接口提供键列、附带列、类型和编码，按投影、过滤、排序求出需要的列。缺任何一列都保留回表路径。
2. 为可覆盖候选记录输出槽位和有保证的顺序。把解码成本、预计命中数和回表成本一起比较。
3. 在执行器读取真实载荷，按计划的列映射输出。保留剩余条件和取消检查，更新 EXPLAIN。
4. 增加更新 extra、NULL、删除、查不到值、需要其他列和事务快照的测试。当前 `CoveringPoint` 只支持有符号整数等值键，不能直接复用到这个例子。

## 5. 验证与复现

在仓库根目录执行。第一条覆盖规划与执行相关的九个 crate，第二条单独运行带结果校验的性能基准。

```sh
cargo test --locked -p optimizer -p rewrite -p codegen -p sql -p catalog -p executor -p row-store -p query -p binding --lib
CARGO_PROFILE_RELEASE_DEBUG=0 cargo test --locked --release -p sql --lib compare_paths -- --ignored --nocapture --test-threads=1
```

[SQL 回归测试](../sql/src/session/tests/optimizer.rs) 同时断言路径和查询结果。[基准程序](../sql/src/session/tests/optimizer_bench.rs) 构建 10,000 行 orders、500 行 buyers 和 6 行 tiny。在同一会话内先校验结果，再预热和计时。建表、装载、ANALYZE 和 EXPLAIN 不计入耗时。

- `PLAN` 给出选中的路径，`BENCH` 给出每个批次的单次平均微秒数。
- `ROUND` 的第一项是依次执行 12 条 SQL 的总纳秒数。第二项是同一组 SQL 从解析到编译、不执行查询的总纳秒数，取 20 轮平均。两项单独计时，不能相减来估算执行器耗时。
- 对比旧版本时，将同一基准文件复制到旧源码树的同一位置，在 `session/tests.rs` 声明 `mod optimizer_bench;` 并将 `optimizer.rs` 的 `explain` 改为 `pub(super)`，无需修改旧版生产代码。

### 本轮测量结果

在 macOS arm64、Rust 1.100.0 上，以 `088827552` 为基线，和 `d6df88b1e` 对比。使用相同的 Release 测试程序，单线程按 AB、BA、AB、BA 交替运行。每版取 44 次整组耗时的中位数。单项取 36 个批次均值的中位数。吞吐变化按「旧耗时 ÷ 新耗时 − 1」计算，表内单项不能直接求和替代整组测量。

| 范围 | 基线 | 本轮 | 耗时变化 |
| --- | ---: | ---: | ---: |
| 12 条 SQL 各执行一次 | 12.407 ms | 5.626 ms | −54.7% |
| 12 条 SQL 仅解析到编译 | 153.73 µs | 153.60 µs | −0.1% |
| 高频值，返回 9,000 行 | 9.019 ms | 2.266 ms | −74.9% |
| 稀疏值，返回 20 行 | 34.28 µs | 19.67 µs | −42.6% |
| 统计完整的两表连接 | 550.41 µs | 548.42 µs | −0.4% |
| 主键范围加 LIMIT | 24.51 µs | 24.93 µs | +1.7% |
| 无索引全表过滤 | 2.604 ms | 2.624 ms | +0.8% |

**整组吞吐提高 120.5%**，其中高频值查询占基线整组耗时约七成。主键范围、唯一索引、小表和全表过滤有 0.2% 到 1.7% 的耗时上浮，单次对照不足以判定这些小幅变化是否稳定。对只做点查或需要回表的工作负载，应使用自己的 SQL 分布复测。

单独测 `join::order` 时，构造 2 至 6 张表的链式主键等值连接，第 i 张表估计有 10,000 / i 行，i 从 1 开始。每批 30,000 次搜索，取每版 18 批的中位数。统计完整时，两表从 58.01 ns 降至 30.49 ns，六表从 187.06 ns 降至 95.53 ns，各规模搜索吞吐提高 82.8% 至 95.8%。该测试只计搜索函数，整条 SQL 还需要解析、权限检查、绑定和构造算子。

这些数据覆盖本地 Rust 库和进程内会话。正式提交 PR 前仍需用独立的 seekdb_test 核对 EXPLAIN 文本、结果和列元数据。
