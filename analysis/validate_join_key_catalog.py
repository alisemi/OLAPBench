#!/usr/bin/env python3
"""
Check analysis/join_keys.csv against the captured plans: run every
ExtractionSQL on a live Umbra database and compare its row count with
the exact_cardinality the plan recorded for that join input.

Each catalog row is reported as one of:
  OK        row count == plan's exact count
  LE        row count <  plan's exact count (expected: the plan counts
            rows that slipped through Umbra's Bloom filters, the
            reconstructed query filters exactly)
  MISMATCH  anything else -- worth investigating (except for
            indexnljoin rows, whose lookup side the plan reports as 0)
  ERR       the query failed

Can be run from any directory:

    .venv/bin/python analysis/validate_join_key_catalog.py --scale 1

--scale picks test/umbra/tpchSf<scale>.csv and
analysis/results/join_keys_tpchSf<scale>.csv (see naming.py).
"""
import argparse
import csv
import decimal
import os
import sys
from collections import Counter

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from naming import REPO_ROOT, plans_for_scale, resolve_catalog  # noqa: E402

sys.path.insert(0, REPO_ROOT)

from benchmarks.benchmark import benchmarks  # noqa: E402
from dbms.dbms import database_systems  # noqa: E402
from extract_join_key_values import DEFAULT_DATA_DIR, DEFAULT_DB_DIR, stream_and_discard  # noqa: E402
from join_key_catalog import collect_joins, determine_build_probe, get_cardinality, parse_json  # noqa: E402


def expected_counts(plans_path):
    """(Query, "J<id>", side) -> exact_cardinality of that join input."""
    expected = {}
    for _, row in pd.read_csv(plans_path).iterrows():
        plan = parse_json(row["plan"])
        if not plan or not plan.get("queryPlan"):
            continue
        for join in collect_joins(plan["queryPlan"]):
            children = join.get("_children", [])
            if len(children) < 2:
                continue
            build, probe = determine_build_probe(children[0], children[1])
            join_name = f"J{join['_attrs']['operator_id']}"
            expected[(row["query"], join_name, "build")] = get_cardinality(build)[1]
            expected[(row["query"], join_name, "probe")] = get_cardinality(probe)[1]
    return expected


def classify(got, expected):
    if isinstance(got, str):
        return "ERR"
    if expected is None:
        return "MISMATCH"
    if got == expected:
        return "OK"
    return "LE" if got < expected else "MISMATCH"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--plans", default=None,
                        help="captured plan CSV the catalog was built from (default: test/umbra/tpchSf<scale>.csv)")
    parser.add_argument("--catalog", default=None,
                        help="join key catalog CSV (default: analysis/results/join_keys_tpchSf<scale>.csv)")
    parser.add_argument("--scale", type=str, default=None,
                        help="TPC-H scale factor (default: read from the catalog name, else 1)")
    parser.add_argument("--db", dest="db_dir", default=DEFAULT_DB_DIR, help="database directory (default: <repo>/db)")
    parser.add_argument("--data", dest="data_dir", default=DEFAULT_DATA_DIR, help="data directory (default: <repo>/data)")
    args = parser.parse_args()
    args.catalog, args.scale, _ = resolve_catalog(args.catalog, args.scale)
    args.plans = os.path.abspath(args.plans) if args.plans else plans_for_scale(args.scale)
    print(f"Catalog: {args.catalog}\nPlans:   {args.plans}\nScale:   {args.scale}")

    expected = expected_counts(args.plans)
    with open(args.catalog, newline="") as catalog_file:
        rows = [row for row in csv.DictReader(catalog_file) if row.get("Traceable") == "True"]

    data_dir = os.path.abspath(args.data_dir)
    db_dir = os.path.abspath(args.db_dir)
    os.chdir(REPO_ROOT)  # the benchmark/DBMS code expects the repository root
    os.makedirs(db_dir, exist_ok=True)
    os.makedirs(data_dir, exist_ok=True)
    benchmark = benchmarks()["tpch"].instantiate(data_dir, {"scale": decimal.Decimal(args.scale)})
    benchmark.dbgen()

    counts, summary = {}, Counter()
    with database_systems()["umbra"].instantiate(
        benchmark, db_dir, data_dir, {"version": "latest"}, {"usedirectio": True}
    ) as dbms:
        dbms.load_database()
        for row in rows:
            sql = row["ExtractionSQL"]
            if sql not in counts:
                try:
                    counts[sql] = stream_and_discard(dbms.cursor, sql)
                except Exception as error:  # report and keep going
                    counts[sql] = f"ERR {str(error).splitlines()[0]}"
            want = expected.get((row["Query"], row["Join"], row["Side"]))
            got = counts[sql]
            status = classify(got, want)
            summary[status] += 1
            print(f"{status:8} {row['Query']:7} {row['Join']:4} {row.get('Physical', ''):13} "
                  f"{row['Side']:5} got={got} plan={want}")

    print("\nSummary: " + ", ".join(f"{status}={summary[status]}" for status in ("OK", "LE", "MISMATCH", "ERR")))


if __name__ == "__main__":
    main()
