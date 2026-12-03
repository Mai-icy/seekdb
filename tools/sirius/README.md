# Owner-thread Arrow queries

seekdb plans and authorizes a non-locking text `SELECT`. Its SQL worker calls
Sirius in process. The SeekDB exporter converts its logical plan directly to
Substrait. The cached plan owns a template; each execution fills its own
parameters and passes the resulting bytes and Arrow scan binding to Sirius.
When a scan needs data, Sirius calls back on that same thread. The Arrow reader
pulls the projected columns through a nested SQL cursor using the original
snapshot. Sirius copies each bounded batch into its accounted buffers and sends
work to its GPU workers. The SQL worker fetches the materialized result through
the original MySQL connection. The owner API returns an Arrow stream, which
seekdb converts to SQL rows in batches. Rebuild both components for v5.

The SQL worker binds each scan occurrence separately, including aliases in a
self join. Sources can contain signed integers, floats, dates, decimal values
up to precision 38, or `utf8mb4_bin` text. An unsupported plan returns an
error. SeekDB checks cancellation between source rows and after execution
returns.

## Build and run

Build seekdb with `python3 build.py init` and
`python3 build.py build //src/observer:seekdb`. Build Sirius's companion
`feat/seekdb-arrow-owner-in-tree` branch on Linux with
`SIRIUS_BUILD_SHARED=ON` and build the `sirius_shared` target. The connector
is part of that Sirius build. Its installed
`sirius-c/context/seekdb_owner.h` defines the C ABI v5 used by seekdb. The checked-in
`sirius_owner_api.h` contains the matching declaration for standalone seekdb
builds.

Set these variables in the seekdb process environment before startup.

```sh
export SEEKDB_SIRIUS_LIBRARY=/absolute/sirius-build/libsirius.so
export SEEKDB_SIRIUS_CONFIG=/absolute/sirius.yaml
```

```sql
CREATE TABLE sales (id BIGINT PRIMARY KEY);
INSERT INTO sales VALUES (1), (2), (3);
SELECT COUNT(*) FROM sales WHERE id >= 2;
SET execution_backend = 'gpu';
SELECT COUNT(*) FROM sales WHERE id >= 2;
SET execution_backend = 'cpu';
```

Both counts should return 2.

### Read-only checkpoint scan

After finishing writes, set the target tables to `READ ONLY`, freeze their
tablets and wait for the flush to complete. Capture `SELECT CURRENT_SCN()`
and start seekdb with `SEEKDB_SIRIUS_CHECKPOINT_SCN` set to that SCN. In this
mode, GPU queries use a storage cursor at the configured SCN for each input.
The reader supports non-partitioned tables and the Arrow input types listed above.
Compare with a CPU query using `AS OF SNAPSHOT <SCN>`. GPU queries in this mode
use the configured SCN and reject an explicit `AS OF SNAPSHOT` clause.

The standalone Arrow reader tests require CMake and GoogleTest.

```sh
cmake -S tools/sirius -B build/sirius-reader -DBUILD_TESTING=ON
cmake --build build/sirius-reader
ctest --test-dir build/sirius-reader --output-on-failure
```

### Arrow checkpoint pin

When `SEEKDB_SIRIUS_CHECKPOINT_SCN` is configured, an administrator with the
`SUPER` privilege can load the selected columns of a table in the current
database. Live and checkpoint queries share the owner API's `execute` entry point.
Checkpoint queries supply the input identities used to find pins and scan
storage for inputs that the cache cannot serve.

```sql
CALL sirius_pin_table('lineitem',
                      'l_shipdate,l_discount,l_quantity,l_extendedprice');
SET execution_backend = 'gpu';
```

The call takes two string literals and uses the existing checkpoint reader to
fill Sirius's Host pin with Arrow batches from a non-partitioned, read-only
table. The cache matches the table, schema
version, checkpoint SCN and requested stable column IDs. A narrower or reordered
projection can use the same pin. A query that needs uncached columns uses the
ordinary checkpoint reader.

Calling again with columns already covered is idempotent. A new column layout
replaces the previous pin for that table after the new pin is ready. The pin
lasts for the life of the Sirius context. The Arrow importer needs contiguous
temporary host space for its bounded input batch.
