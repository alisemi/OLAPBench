# Join key extraction (Umbra, TPC-H)

These scripts find every join in the TPC-H queries and produce, for each side of each join, a SQL query that returns exactly the key values that flow into that join at runtime. The goal is to later feed those values into different hash functions and measure how evenly they partition.

Nothing here modifies the existing benchmark code. Everything lives in this `analysis/` folder:

| File | What it does | Needs a database? |
|---|---|---|
| [run_pipeline.py](run_pipeline.py) | Runs the steps below in order for one input | Only for the database steps |
| [analysis.py](analysis.py) | Join statistics (sizes of each join's inputs) plus a full text report of every plan | No (reads a CSV only) |
| [join_key_catalog.py](join_key_catalog.py) | Reads captured Umbra query plans and writes a catalog of join keys, one extraction query per key | No (reads a CSV only) |
| [validate_join_key_catalog.py](validate_join_key_catalog.py) | Runs each catalog query and compares its row count with the count Umbra recorded in the plan | Yes (starts Umbra in Docker) |
| [extract_join_key_values.py](extract_join_key_values.py) | Runs each catalog query and streams the key values (counted and discarded) | Yes |
| [extract_join_key_values.py](extract_join_key_values.py) `--partition-plots` | Loads the key values and plots how evenly 8 partition/hash functions split them (one PDF) | Yes |
| [join_indices.py](join_indices.py) | For every join, which build-side and probe-side tuples end up in the join result (index sets, NumPy) | Yes |
| [naming.py](naming.py) | The shared file-naming convention (not run directly) | — |
| [common.py](common.py) | Shared helpers for the database scripts: starting/loading Umbra, `--db`/`--data`, reading results via COPY (not run directly) | — |

## Quick start

Docker must be running and `.venv` must exist (`./setup.sh`). Commands are written from the repository root, but every script works from any directory.

```bash
# 1. Capture query plans (only needed once per scale factor).
#    Set "scale: 1" under benchmarks in test/umbra.benchmark.yaml first.
#    Writes test/umbra/tpchSf1.csv
./benchmark.sh test/umbra.benchmark.yaml

# 2. Run the whole analysis for that input
.venv/bin/python analysis/run_pipeline.py --scale 1
```

### `run_pipeline.py`

```
.venv/bin/python analysis/run_pipeline.py [--scale N | --input FILE] [--steps LIST] [--seed N] [--all-joins]
```

| Option | Default | Meaning |
|---|---|---|
| `--scale` | `1` | Uses `test/umbra/tpchSf<N>.csv` and loads TPC-H scale N into Umbra |
| `--input` | — | Another plan file instead. For the database steps its name must contain `Sf<N>`, so the scale is known |
| `--steps` | `analysis,catalog,plots` | Which steps to run, from `analysis`, `catalog`, `validate`, `indices`, `extract`, `plots`. They always run in that order |
| `--seed`, `--all-joins` | `42`, off | Passed on to the plots step (see step 5) |

The pipeline stops at the first step that fails. Each database step starts and loads its own Umbra instance, so running both `validate` and `plots` loads the database twice.

Examples:
- `--scale 10 --steps analysis,catalog` builds only the files that don't need a database (seconds).
- `--scale 1 --steps validate` re-checks an existing catalog.

### Output files and naming

Every output goes to `analysis/results/` and ends with the **input tag**, which is the plan file's name without `.csv`. For `test/umbra/tpchSf1.csv` the tag is `tpchSf1`:

| File | Made by | Contents |
|---|---|---|
| `join_statistics_tpchSf1.csv` | `analysis.py` | Per join: Umbra join type (`inner`, `leftsemi`, `leftanti`, `rightanti`, ...) and method (`hash`, `index`, `singleton`), tuples, key size and data column sizes (a JSON array of per-column bytes) of build and probe input, output tuples |
| `plan_report_tpchSf1.txt` | `analysis.py` | Full report of every query's plan, pipelines and joins (what `analysis.py` used to print) |
| `join_keys_tpchSf1.csv` | `join_key_catalog.py` | The join key catalog |
| `partition_plots_tpchSf1.pdf` | `extract_join_key_values.py --partition-plots` | Partition-quality plots |
| `partition_stats_tpchSf1.csv` | `extract_join_key_values.py --partition-plots` | The numbers behind those plots |
| `join_indices_tpchSf1/` | `join_indices.py` | One `<query>_<join>.npz` per join with the matched index sets |
| `join_indices_tpchSf1.csv` | `join_indices.py` | One summary row per join |

The database scripts read the scale factor back from the catalog's name (`join_keys_tpchSf10.csv` → scale 10). They stop with an error if an explicit `--scale` doesn't match, so a catalog can't accidentally be run against a database of the wrong size.

Every script also works on its own (steps 2–6 below). Each takes `--scale N` (default 1) and derives its input and output names from it. Paths you pass yourself (`--input`, `--output`, `--catalog`, …) are relative to your current directory. TPC-H data and the Umbra database go to `data/` and `db/` at the repository root.

## Step 1: capturing plans

`benchmark.sh` with [test/umbra.benchmark.yaml](../test/umbra.benchmark.yaml) runs all 22 TPC-H queries on Umbra. Because `query_plan.retrieve` and `system_representation` are enabled, it stores each query's full plan in the `plan` column of `test/umbra/tpchSf<scale>.csv`. That plan includes the real row count of every operator (`exact_cardinality`).

## Step 2: `join_key_catalog.py`

```
.venv/bin/python analysis/join_key_catalog.py [--scale N | --input FILE] [--output FILE]
```

| Option | Default | Meaning |
|---|---|---|
| `--scale` | `1` | Reads `test/umbra/tpchSf<N>.csv` |
| `--input` | — | Another captured plan CSV; overrides `--scale` |
| `--output` | `analysis/results/join_keys_<tag>.csv` | Catalog to write |

The script needs no database connection. It prints a summary, lists any keys it could not handle, and writes the catalog.

### Catalog columns (`join_keys_<tag>.csv`)

One row per key column per join side. A join on two columns produces two rows per side.

| Column | Meaning |
|---|---|
| `Query` | TPC-H query file, e.g. `8.sql` |
| `Join` | Join operator id in the plan, e.g. `J6` (Join[6] in Umbra's plan view) |
| `Physical` | How Umbra executed the join: `hashjoin`, `indexnljoin` (looks rows up by key, no hashing) or `singletonjoin` (joins with a one-row result). **For hash-function testing, use `hashjoin` rows.** |
| `Side` | `build` (the input whose keys go into the hash table) or `probe` (the input whose keys are looked up). The side with fewer rows counts as build, the same rule `analysis.py` uses. |
| `RawIU` | Umbra's internal name for the key, e.g. `l_orderkey20` |
| `Table`, `Column` | The table column the key comes from. Empty if the key is computed, e.g. the output of a `GROUP BY`. |
| `Traceable` | `True` if an extraction query could be built |
| `KeySQL` | One query per side returning *all* its key columns from the same rows (`k0`, `k1`, …); used for the partition plots |
| `ExtractionSQL` | The query returning that side's key values: one row per tuple entering the join, duplicates included |
| `Incomplete` | `True` if some filter couldn't be translated and was left out, so the query returns *more* values than really reach the join. Currently 0 rows. |

### How the extraction query is built

A join side in the plan is a tree of operators (table scans, joins, grouping, filters). The script turns that tree back into one SQL query that has the same shape:

| Plan operator | Becomes |
|---|---|
| TableScan | `FROM table AS t<id>` plus that scan's own filters (`WHERE l_shipdate <= …`) |
| Inner Join | Both inputs in the `FROM` list, with the join condition in `WHERE` |
| Semi / anti join | `[NOT] EXISTS (SELECT 1 FROM … WHERE …)` |
| GroupBy | A `(SELECT … GROUP BY …) AS g<id>` subquery |
| Select (e.g. HAVING) | Extra `WHERE` conditions |
| Map | Computed columns |
| Early execution, PipelineBreakerScan (a reused subquery, as in Q15) | Their input, with Umbra's renamed columns mapped back |

Example: the build side of Q8's J6 becomes

```sql
SELECT t11.l_suppkey AS keycol
FROM part AS t10, lineitem AS t11, orders AS t12, customer AS t13
WHERE (t10.p_type = 'ECONOMY ANODIZED STEEL') AND (t10.p_partkey = t11.l_partkey)
  AND (t12.o_orderdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31') AND (t11.l_orderkey = t12.o_orderkey)
  AND (t13.c_nationkey IN (1, 2, 3, 17, 24)) AND (t12.o_custkey = t13.c_custkey)
```

**Pre-filters pushed down from other joins.** Umbra often pre-filters a table scan using keys from a join higher up. In the plan these appear as restrictions with mode `joinfilter` (a Bloom filter) or `minmax` (a value range), and each one names the join that created it (`op`). The script handles them in two ways:
- If that join is already part of the rendered query, the pre-filter is skipped because the join itself does the exact filtering.
- If not (typically the join being catalogued, filtering its own input), it's written out against that join's other input. A `joinfilter` becomes `col IN (SELECT …)`. A `minmax` becomes `col BETWEEN (SELECT MIN …) AND (SELECT MAX …)`, because that range check is all Umbra's filter really does.

**Constants.** Umbra stores dates as Julian day numbers, decimals as unscaled integers, and single characters as character codes (`82` = `'R'`). These are converted back into SQL literals.

## Step 3: `extract_join_key_values.py`

```
.venv/bin/python analysis/extract_join_key_values.py [--catalog FILE] [--scale N] [--db DIR] [--data DIR]
```

| Option | Default | Meaning |
|---|---|---|
| `--scale` | `1`, or read from the catalog name | TPC-H scale factor of the database to load |
| `--catalog` | `analysis/results/join_keys_tpchSf<scale>.csv` | Catalog from step 2 |
| `--db` | `db/` at the repository root | Umbra database directory |
| `--data` | `data/` at the repository root | Generated TPC-H data directory |

The script generates the TPC-H data if needed, starts Umbra in Docker, loads the data, and runs each distinct `ExtractionSQL` once. Many catalog rows share the same query. Results are streamed through `COPY (…) TO STDOUT` into a sink that only counts rows, so nothing is stored in memory or on disk. Output per query:

```
  lineitem.l_suppkey       rows=2,603 time=0.05s
    sql: SELECT t11.l_suppkey AS keycol FROM part AS t10, lineitem AS t11, ...
    used by: 8.sql:J6:build
```

Computed keys are shown as `(derived).<RawIU>`. To actually use the values later (e.g. hash them), replace `_NullSink` with a consumer.

## Step 4: `validate_join_key_catalog.py`

```
.venv/bin/python analysis/validate_join_key_catalog.py [--plans FILE] [--catalog FILE] [--scale N] [--db DIR] [--data DIR]
```

`--scale N` (default 1) picks `--plans test/umbra/tpchSf<N>.csv` and `--catalog analysis/results/join_keys_tpchSf<N>.csv`. `--db` and `--data` default as in step 3. Runs every query and compares its row count with the `exact_cardinality` the plan recorded for that join input:

| Status | Meaning |
|---|---|
| `OK` | Same count |
| `LE` | Slightly fewer rows than the plan. Expected: Umbra's Bloom filters let some non-matching rows through and the plan counts them; the SQL filters exactly. |
| `MISMATCH` | Needs a look. The exception is `indexnljoin` rows: the lookup side isn't scanned, so the plan reports 0 for it. |
| `ERR` | The query failed |

Current result at scale 1: `OK=81, LE=16 (1–22% below the plan), MISMATCH=2 (both indexnljoin), ERR=0`.

## Step 5: partition plots (`extract_join_key_values.py --partition-plots`)

```
.venv/bin/pip install matplotlib        # once; also listed in requirements.txt
.venv/bin/python analysis/extract_join_key_values.py --scale 1 --partition-plots [--plot-dir DIR] [--seed N] [--all-joins]
```

| Option | Default | Meaning |
|---|---|---|
| `--partition-plots` | off | Load the key values instead of discarding them, and test how evenly each partition function spreads them over 2^d partitions |
| `--plot-dir` | `analysis/results` | Output directory; the files are named `partition_plots_<tag>.pdf` and `partition_stats_<tag>.csv` |
| `--seed` | `42` | Seed for every random parameter (H3, Mult, MultAdd, Tab, and the BLAKE2b key for `ideal`). Printed at the start, so a run can be repeated |
| `--all-joins` | off | Also include `indexnljoin` / `singletonjoin` joins. By default only `hashjoin` rows are used |

Without `--partition-plots` the script behaves exactly as in step 3.

**Which keys:** one key set per (Query, Join, Side). It comes from the catalog's `KeySQL` column, which selects all of that side's key columns from the same rows. Duplicates are kept: one key per tuple entering the join. Each key is treated as an unsigned 64-bit integer. Two special cases:
- **Composite keys** (Q2 J3, Q5 J3, Q9 J4, Q20 J8) are packed as `(k0 << 32) | k1`.
- **Decimal keys** (`ps_supplycost` in Q2 J3) use their unscaled integer (12.34 → 1234), as Umbra stores them.

Both cases are noted on the page title.

**Partition functions** (d = number of partition bits):

| Name | Partition id |
|---|---|
| raw-low | `k & (2^d − 1)`, i.e. no hashing |
| xor-fold | XOR of k's d-bit chunks |
| H3 | top d bits of the XOR of random q_j over k's 1-bits |
| Mult | top d bits of `k·z mod 2^64` (z random, odd) |
| MultAdd | top d bits of `(a·k + b) mod 2^128` (a, b random 128-bit) |
| Tab | top d bits of `T0[b0] ^ … ^ T7[b7]` (8 random tables over k's bytes) |
| Murmur | top d bits of Murmur3's fmix64 finalizer |
| ideal | top d bits of BLAKE2b(k): what "as good as random" looks like |

All functions are vectorized with numpy. At startup, Mult and MultAdd are checked against exact Python big-integer arithmetic.

**Output**
- `partition_plots_<tag>.pdf`: a cover page (seed, function definitions, page index), then one page per key set, ordered by query, join, and build before probe. Each page has:
  - **Summary:** largest ÷ average partition size for d = 1..14, one line per function, on a log scale, with a line at 1.0 (perfectly even). Below it, a table of that ratio per function and d, with the number of empty partitions in parentheses.
  - **d = 4, 8, 12:** one bar chart per function. The **x-axis** is the partition number (0 to 2^d − 1) that the function assigned. The **y-axis** is how many keys landed in that partition. The dashed line is the fair share n/2^d. A flat block at the dashed line means even; tall spikes, or gaps down to 0 (empty partitions), mean skew. All panels in a row share the y-scale. A table on the right lists empty partitions and max/avg.
- `partition_stats_<tag>.csv`: every number behind the plots. Columns: Query, Join, Side, Columns, N, Distinct, Function, D, Partitions, Empty, MaxOverAvg.

How to read it: max/avg close to `ideal` is as good as random. Far above `ideal` (or many empty partitions) means the function is skewed for that key. When a key set has few *distinct* values (e.g. 25 nation keys, shown as `distinct` in the page title), no function can fill more partitions than that, so differences between functions there are mostly luck.

## Step 6: join result indices (`join_indices.py`, pipeline step `indices`)

```
.venv/bin/python analysis/join_indices.py --scale 1 [--input FILE] [--all-joins] [--out-dir DIR] [--db DIR] [--data DIR]
```

For every join, this finds which tuples of the build side and which tuples of the probe side end up in the join's **final result**. A tuple is matched if it meets the whole join condition with at least one tuple on the other side: equal keys, plus any extra condition such as Q21's `l_suppkey <> l_suppkey` or Q7's nation-pair check. The script reads the plan file directly (no catalog needed) and runs its queries on a live Umbra. Only hash joins are included unless `--all-joins` is given.

**What an index is.** Each side's tuples are rendered to SQL exactly as for the key catalog, then numbered 0…n−1 in a fixed order:

```sql
row_number() OVER (ORDER BY <key columns>, <other columns the join condition uses>) - 1
```

Tuples that are equal in all of those columns can come out in any order among themselves. That doesn't matter, because they're indistinguishable to the join: either all of them match or none of them do. Each file stores this ordered side query (`build_sql`/`probe_sql`); run it to get the tuple list that the indices point into, including the keys in the same order.

**What's stored per join type:**

| Join type | `build_idx` / `probe_idx` |
|---|---|
| inner | Each side's tuples that have at least one partner |
| semi | The same; the kept side's set is the join's result |
| anti | The kept side's tuples **without** a partner (the join's result); the other side's array is empty |

**`join_indices_<tag>/<query>_<join>.npz`** (e.g. `8_J6.npz`; load with `numpy.load`):

| Field | Contents |
|---|---|
| `build_idx`, `probe_idx` | Sorted index sets, each index once (`uint32`) |
| `build_size`, `probe_size` | Number of tuples on each side |
| `join_type`, `physical`, `kept_side` | e.g. `leftsemi`, `hashjoin`, `probe` (`kept_side` is empty for inner joins) |
| `key_columns` | e.g. `['l_orderkey=o_orderkey']` |
| `build_sql`, `probe_sql` | The ordered side queries the indices refer to |

```python
import numpy as np
f = np.load("analysis/results/join_indices_tpchSf1/8_J6.npz")
f["build_idx"], f["build_size"], str(f["build_sql"])
```

**`join_indices_<tag>.csv`** has one row per join: Query, Join, Type, Physical, KeptSide, BuildSize, ProbeSize, BuildMatched, ProbeMatched, ResultRows, PlanResultRows, Status.
- `ResultRows` is the number of rows the join produces according to these queries. For semi/anti joins that's the kept side's set size.
- `PlanResultRows` is Umbra's `exact_cardinality` for the join.
- `Status` is `ok` when they agree. Joins that can't be reproduced are listed as `skipped` with the reason.
- `result differs from plan` with a *smaller* ResultRows is expected for a join that sits below another join which pushed a Bloom filter into one of its scans (Q7 J8, Q20 J8 at scale 1). Umbra's Bloom filter lets some non-matching tuples through, and the higher join removes them later. So Umbra's own count for the lower join includes them, while these queries apply that filter exactly.

## `analysis.py` (pipeline step `analysis`)

```
.venv/bin/python analysis/analysis.py [--scale N | --input FILE] [--output FILE] [--report FILE]
```

| Option | Default | Meaning |
|---|---|---|
| `--scale` | `1` | Reads `test/umbra/tpchSf<N>.csv` |
| `--input` | — | Another captured plan CSV; overrides `--scale` |
| `--output` | `analysis/results/join_statistics_<tag>.csv` | Join statistics: one row per join with Umbra's join type and method, the build/probe tuple counts, key and data sizes, and the output tuple count |
| `--report` | `analysis/results/plan_report_<tag>.txt` | Full text report for every query: SQL, plan tree, pipelines, materializations and join details |

The long per-query report now goes to the `--report` file instead of the terminal. The terminal only shows which files were read and written.

## Known limitations

- **Umbra wrong-result bug (worked around):** in Q20's grouped subquery, Umbra returned 0 for `min(l_partkey)` although `l_partkey` is a grouping column. The catalog now maps Umbra's `any()` of a grouping column straight to the key column. That avoids the bug, so Q20 J2/J4's build keys are correct.

- **Q17 J2 (build)** is not extractable. Its key is produced by a `GroupJoin`, a fused join-plus-grouping operator, which isn't translated.
- The build/probe choice is a heuristic (smaller input = build), not read from Umbra.
- The scripts only cover Umbra plan JSON. Other systems' plans have a different format.
- Raw key values are not saved to disk. Only the partition statistics and plots are.
