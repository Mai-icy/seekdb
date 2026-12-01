# Owner-thread Arrow queries

seekdb plans and authorizes a non-locking text `SELECT`. Its SQL worker calls
Sirius in process. The SeekDB exporter converts its logical plan directly to
Substrait. The cached plan owns a template; each execution fills its own
parameters and passes the resulting bytes and Arrow scan binding to Sirius.
When a scan needs data, Sirius calls back on that same thread. The Arrow reader
pulls the projected columns through a nested SQL cursor using the original
snapshot. Sirius copies each bounded batch into its accounted buffers and sends
work to its GPU workers. The SQL worker fetches the materialized result through
the original MySQL connection.

This prototype handles one input scan, projection, simple filters, and
`COUNT`/`SUM` with optional numeric grouping. Sources can contain flat signed
integers, floats, dates, Decimal up to precision 38, or `utf8mb4_bin` text.
Plans outside this subset return an error. seekdb checks cancellation between
source rows and after execution returns.

## Build and run

Build seekdb with `python3 build.py init` and
`python3 build.py build //src/observer:seekdb`. Build Sirius's companion
`feat/seekdb-arrow-owner-in-tree` branch on Linux with
`SIRIUS_BUILD_SHARED=ON` and build the `sirius_shared` target. The connector
is part of that Sirius build. Its installed
`sirius-c/context/seekdb_owner.h` defines the C ABI v3 used by seekdb. The checked-in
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

Both counts should return 2. The standalone Arrow reader tests require CMake
and GoogleTest.

```sh
cmake -S tools/sirius -B build/sirius-reader -DBUILD_TESTING=ON
cmake --build build/sirius-reader
ctest --test-dir build/sirius-reader --output-on-failure
```
